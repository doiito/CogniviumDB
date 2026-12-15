//! Copy catalog or document records under a common healthy head, then encode outside the lock.
use std::sync::{MutexGuard, TryLockError};
use std::time::Duration;

use bytes::Bytes;
use cognivium_common::{Deadline, SharedMemoryBudget};
use serde::Serialize;

use super::{EncryptedDatabaseRuntime, Inner, common_ready_head_locked};
use crate::engine::{Error, Result, SchemaKind, query_wire::QueryWireMemory, schema_list};
use crate::model::{
    ContextRecord, OntologyRecord, ProjectionSetRecord, SchemaListResponse, ShapeSetRecord,
};

#[derive(Serialize)]
#[serde(untagged)]
enum Records {
    Contexts(SchemaListResponse<ContextRecord>),
    Shapes(SchemaListResponse<ShapeSetRecord>),
    Ontologies(SchemaListResponse<OntologyRecord>),
    Projections(SchemaListResponse<ProjectionSetRecord>),
}

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn encode_schema_list(
        &self,
        kind: SchemaKind,
        tenant: &str,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
        wire: &QueryWireMemory,
    ) -> Result<Bytes> {
        let records = {
            let inner = self.semantic_read_lock(deadline)?;
            common_ready_head_locked(&inner)?;
            let state = &inner.replayed.state;
            match kind {
                SchemaKind::Context => {
                    Records::Contexts(schema_list::contexts(state, tenant, memory, deadline)?)
                }
                SchemaKind::ShapeSet => {
                    Records::Shapes(schema_list::shape_sets(state, tenant, memory, deadline)?)
                }
                SchemaKind::Ontology => {
                    Records::Ontologies(schema_list::ontologies(state, tenant, memory, deadline)?)
                }
                SchemaKind::ProjectionSet => Records::Projections(schema_list::projection_sets(
                    state, tenant, memory, deadline,
                )?),
            }
        };
        wire.encode_bounded(
            &records,
            schema_list::MAX_SCHEMA_LIST_RESPONSE_BYTES,
            deadline,
        )
    }

    pub(in crate::engine) fn encode_semantic_document(
        &self,
        tenant: &str,
        id: &str,
        snapshot: Option<u64>,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
        wire: &QueryWireMemory,
    ) -> Result<Bytes> {
        use crate::engine::semantic_read;
        let (record, _copy_owner) = {
            let inner = self.semantic_read_lock(deadline)?;
            common_ready_head_locked(&inner)?;
            semantic_read::copy_document(
                &inner.replayed.state,
                tenant,
                id,
                snapshot,
                memory,
                deadline,
            )?
        };
        wire.encode_bounded(
            &record,
            semantic_read::MAX_SEMANTIC_READ_RESPONSE_BYTES,
            deadline,
        )
    }

    pub(in crate::engine) fn export_semantic_document(
        &self,
        tenant: &str,
        id: &str,
        request: &crate::model::SemanticExportRequest,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
        wire: &QueryWireMemory,
    ) -> Result<crate::model::SemanticDocumentExport<Bytes>> {
        use crate::engine::{context_registration_memory, semantic::export, semantic_state_memory};
        let (document, context, snapshot, _working) = {
            let inner = self.semantic_read_lock(deadline)?;
            common_ready_head_locked(&inner)?;
            let (document, context, snapshot) =
                export::inputs(&inner.replayed.state, tenant, id, request, deadline)?;
            // Account for the owned inputs and transient verified/compacted trees,
            // plus the formatted output while its wire reservation is acquired.
            let inputs = semantic_state_memory::document_clone_bytes(document)?.saturating_add(
                context_registration_memory::context_record_clone_bytes(context)?,
            );
            let bytes = inputs
                .saturating_mul(4)
                .saturating_add(request.maximum_bytes.saturating_mul(2));
            let owner = memory.reserve(bytes).map_err(|err| Error::Backpressure {
                code: "SEMANTIC_EXPORT_MEMORY".into(),
                message: err.message,
            })?;
            (document.clone(), context.clone(), snapshot, owner)
        };
        export::render(document, context, snapshot, request, deadline, |output| {
            wire.own_content(output)
        })
    }

    pub(in crate::engine) fn with_semantic_state<T>(
        &self,
        deadline: Deadline,
        read: impl FnOnce(&crate::engine::State) -> Result<T>,
    ) -> Result<T> {
        let inner = self.semantic_read_lock(deadline)?;
        common_ready_head_locked(&inner)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        read(&inner.replayed.state)
    }

    fn semantic_read_lock(&self, deadline: Deadline) -> Result<MutexGuard<'_, Inner>> {
        let mut delay = Duration::from_millis(1);
        loop {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            match self.inner.try_lock() {
                Ok(guard) => return Ok(guard),
                Err(TryLockError::Poisoned(_)) => {
                    return Err(Error::RecoveryRequired {
                        code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                        message: "encrypted database runtime requires authenticated reopen".into(),
                    });
                }
                Err(TryLockError::WouldBlock) => {
                    std::thread::sleep(delay.min(deadline.remaining()));
                    delay = (delay * 2).min(Duration::from_millis(32));
                }
            }
        }
    }
}
