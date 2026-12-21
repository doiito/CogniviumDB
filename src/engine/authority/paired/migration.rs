//! Administrative migration, never a tenant-level mutation. A borrowed job
//! cannot be transferred to another database or resumed across a reopen.
use super::*;
use cognivium_common::StableError;
use cognivium_storage_columnar::PhysicalRow;
use cognivium_storage_local::{BaseRewriteCursor, ReversibleBaseCodec};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BgeM3ProjectionFormat {
    JsonV1,
    BinaryF32,
}

/// Cursor for a fixed database and commit. After interruption start a new
/// migration from the first base. A converted segment is inspected but not
/// rewritten. Between steps no commit or maintenance guard remains held.
pub struct BgeM3ProjectionMigration<'db> {
    db: &'db Database,
    head: CommitSeq,
    model: BgeM3,
    binary: bool,
    cursor: Option<BaseRewriteCursor>,
    finished: bool,
}

impl std::fmt::Debug for BgeM3ProjectionMigration<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BgeM3ProjectionMigration")
            .field("head", &self.head)
            .field("binary", &self.binary)
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct BgeM3ProjectionProgress {
    pub generation: u64,
    pub input_rows: usize,
    pub input_bytes: usize,
    pub changed_rows: usize,
    pub original_payload_bytes: usize,
    pub replacement_payload_bytes: usize,
    pub output_segments: usize,
    pub output_bytes: usize,
    pub maximum_buffered_bytes: usize,
    pub finished: bool,
}

impl Database {
    /// Host-only, whole-database maintenance on a checkpointed plaintext head.
    /// Open with the desired write policy and the matching precomputed model.
    /// Checkpoint first. If writes advance the head, checkpoint and start over.
    /// Rolling back active projections does not convert existing backup copies.
    pub fn begin_bge_m3_projection_migration(
        &self,
        expected_head: u64,
        target: BgeM3ProjectionFormat,
    ) -> Result<BgeM3ProjectionMigration<'_>> {
        self.ensure_writable()?;
        let binary = target == BgeM3ProjectionFormat::BinaryF32;
        if self.device_io_runtime.binary_bge_m3_projections != binary {
            return Err(Error::InvalidInput(
                "migration target must match the database write policy".into(),
            ));
        }
        let provider = &self
            .config
            .precomputed_sparse
            .as_ref()
            .ok_or_else(|| {
                Error::InvalidInput("migration requires the original BGE-M3 model identity".into())
            })?
            .provider;
        let model = BgeM3::from_identity(provider.model.clone()).map_err(resource_error)?;
        if self.state.read().map_err(lock_error)?.commit_seq != expected_head {
            return Err(changed());
        }
        Ok(BgeM3ProjectionMigration {
            db: self,
            head: CommitSeq(expected_head),
            model,
            binary,
            cursor: None,
            finished: false,
        })
    }
}

fn changed() -> Error {
    Error::Conflict("BGE-M3 projection maintenance needs a stable checkpointed head".into())
}

fn maintenance_error(error: StableError) -> Error {
    match error.code.as_str() {
        "BASE_REWRITE_CONFLICT" => changed(),
        "DEADLINE_EXCEEDED" => Error::DeadlineExceeded,
        "BUDGET_EXCEEDED" => resource_error(error),
        _ => storage_error(error),
    }
}

impl BgeM3ProjectionMigration<'_> {
    /// Advance at most one input segment. Return None after the final receipt.
    /// Each attempted pass spends the whole input row and byte allowance up
    /// front. A changed segment also spends one pass and output payload bytes.
    pub fn next_segment(
        &mut self,
        work: &mut ResourceBudget,
    ) -> Result<Option<BgeM3ProjectionProgress>> {
        if self.finished {
            return Ok(None);
        }
        let db = self.db;
        let runtime = db
            .projection_migration
            .as_ref()
            .ok_or_else(|| Error::Conflict("projection maintenance is unavailable".into()))?;
        work.tighten_deadline(runtime.deadline());
        work.check_deadline().map_err(maintenance_error)?;
        let _commit = db.try_lock_commit()?;
        if db.state.read().map_err(lock_error)?.commit_seq != self.head.0 {
            return Err(changed());
        }
        let codec = Codec {
            model: &self.model,
            binary: self.binary,
            memory: runtime.memory(),
            deadline: work.deadline(),
        };
        let result = db
            .storage
            .rewrite_next_base(self.head, self.cursor, &codec, work)
            .map_err(maintenance_error)?;
        self.cursor = result.next;
        self.finished = self.cursor.is_none();
        Ok(Some(BgeM3ProjectionProgress {
            generation: result.generation,
            input_rows: result.input_rows,
            input_bytes: result.input_bytes,
            changed_rows: result.changed_rows,
            original_payload_bytes: result.original_payload_bytes,
            replacement_payload_bytes: result.replacement_payload_bytes,
            output_segments: result.output_segments,
            output_bytes: result.output_bytes,
            maximum_buffered_bytes: result.maximum_buffered_bytes,
            finished: self.finished,
        }))
    }
}

struct Codec<'a> {
    model: &'a BgeM3,
    binary: bool,
    memory: &'a SharedMemoryBudget,
    deadline: Deadline,
}

fn invalid() -> StableError {
    StableError::new(
        "INVALID_BGE_PROJECTION",
        "BGE-M3 projection did not match its physical identity or model",
    )
}

impl Codec<'_> {
    fn transcode<T: AuthorityObject>(
        &self,
        row: &PhysicalRow,
        binary: bool,
    ) -> cognivium_common::Result<Option<Vec<u8>>> {
        if row.schema_version != 1 {
            return Err(invalid());
        }
        let packed = row.payload.starts_with(MAGIC);
        if !packed && (!binary || !may_have_pair(&row.payload)) {
            return Ok(None);
        }
        self.deadline.check()?;
        let needed = read::retrieval_decoder_bytes(row.payload.len()).map_err(|_| invalid())?;
        let _scratch = self.memory.reserve(needed)?;
        // Every change passes through this branch in one direction. Prove
        // key, version and model before permitting the new representation.
        let result = if packed {
            let parsed = unpack::<T>(&row.payload, self.deadline);
            self.deadline.check()?;
            let stored = parsed.map_err(|_| invalid())?;
            let obj = &stored.object;
            if obj.system_from() == 0
                || obj.system_from() != row.commit_seq.0
                || obj.system_to().is_some()
                || object_key::<T>(obj.tenant(), obj.id()) != row.resource_id
                || split(&row.payload).map_err(|_| invalid())?.identity
                    != serialized(self.model.identity()).map_err(|_| invalid())?
            {
                return Err(invalid());
            }
            if binary {
                Ok(None)
            } else {
                serialized(&stored).map(Some)
            }
        } else {
            encode::<T>(&row.payload, self.model, self.deadline)
        };
        self.deadline.check()?;
        result.map_err(|_| invalid())
    }

    fn apply(&self, row: &PhysicalRow, binary: bool) -> cognivium_common::Result<Option<Vec<u8>>> {
        match row.type_url.as_str() {
            Claim::TYPE_URL => self.transcode::<Claim>(row, binary),
            Observation::TYPE_URL => self.transcode::<Observation>(row, binary),
            _ => Ok(None),
        }
    }
}

impl ReversibleBaseCodec for Codec<'_> {
    fn convert(&self, row: &PhysicalRow) -> cognivium_common::Result<Option<Vec<u8>>> {
        self.apply(row, self.binary)
    }
    fn restore(&self, row: &PhysicalRow) -> cognivium_common::Result<Vec<u8>> {
        self.apply(row, !self.binary)?.ok_or_else(invalid)
    }
}

#[cfg(test)]
#[test]
fn codec_binds_identity_model_and_original_budget() {
    use super::tests::{model, observation};
    let model = model();
    let value = object_mutation(&observation(&model)).unwrap();
    let mut row = PhysicalRow {
        resource_id: value.resource_id,
        commit_seq: CommitSeq(1),
        type_url: value.type_url,
        schema_version: 1,
        operation: cognivium_storage_columnar::RowOperation::Put,
        payload: value.payload,
    };
    let memory = SharedMemoryBudget::new(read::retrieval_decoder_bytes(row.payload.len()).unwrap());
    let codec = Codec {
        model: &model,
        binary: true,
        memory: &memory,
        deadline: Deadline::unbounded(),
    };
    let tiny = SharedMemoryBudget::new(1);
    assert!(
        Codec {
            memory: &tiny,
            ..codec
        }
        .convert(&row)
        .is_err()
    );
    let raw = std::mem::take(&mut row.payload);
    row.payload = encode::<Observation>(&raw, &model, codec.deadline)
        .unwrap()
        .unwrap();
    assert_eq!(codec.restore(&row).unwrap(), raw);
    let other =
        BgeM3::from_sha256(&"d".repeat(64), &"b".repeat(64), &"c".repeat(64), 8192).unwrap();
    assert!(
        Codec {
            model: &other,
            ..codec
        }
        .restore(&row)
        .is_err()
    );
    row.commit_seq = CommitSeq(2);
    assert!(codec.restore(&row).is_err());
    row.commit_seq = CommitSeq(1);
    row.resource_id = object_key::<Observation>("other", "id");
    assert!(codec.restore(&row).is_err());
    assert_eq!(memory.usage().used, 0);
}
