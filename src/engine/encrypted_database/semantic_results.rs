//! Reads authenticated semantic results and encodes owned rows after releasing the database lock.
use super::{EncryptedDatabase, State};
use crate::Result;
use crate::engine::{
    SchemaKind, SchemaReadScope, SemanticReadScope,
    schema_page::{self, SchemaPageSource, token::SchemaPageSigner},
    semantic_page::{self, SemanticPageSource, SemanticStateSource, token::SemanticPageSigner},
    semantic_read,
};
use crate::model::{ProjectionRowsPageRequest, SchemaPageRequest, SemanticDerivedPageRequest};
use bytes::Bytes;
use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};

impl SemanticPageSource for EncryptedDatabase {
    fn page_signer(&self) -> &SemanticPageSigner {
        &self.semantic_page_signer
    }
}

impl SemanticStateSource for EncryptedDatabase {
    fn page_memory(&self) -> &SharedMemoryBudget {
        self.resources.resource_governor.retained_memory()
    }
    fn with_semantic_state<T>(
        &self,
        deadline: Deadline,
        read: impl FnOnce(&State) -> Result<T>,
    ) -> Result<T> {
        self.runtime.with_semantic_state(deadline, read)
    }
}

impl SchemaPageSource for EncryptedDatabase {
    fn schema_signer(&self) -> &SchemaPageSigner {
        &self.schema_page_signer
    }
}

impl EncryptedDatabase {
    pub(crate) fn reserve_schema_page_input(&self, bytes: usize) -> Result<MemoryReservation> {
        self.page_memory()
            .reserve(bytes)
            .map_err(schema_page::page_memory_error)
    }

    pub(crate) fn encode_schema_page(
        &self,
        kind: SchemaKind,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let wire = &self.resources.query_wire_memory;
        match kind {
            SchemaKind::Context => wire.encode_bounded(
                &self.context_page_with_deadline(tenant, scope, request, deadline)?,
                request.maximum_output_bytes,
                deadline,
            ),
            SchemaKind::ShapeSet => wire.encode_bounded(
                &self.shape_set_page_with_deadline(tenant, scope, request, deadline)?,
                request.maximum_output_bytes,
                deadline,
            ),
            SchemaKind::Ontology => wire.encode_bounded(
                &self.ontology_page_with_deadline(tenant, scope, request, deadline)?,
                request.maximum_output_bytes,
                deadline,
            ),
            SchemaKind::ProjectionSet => wire.encode_bounded(
                &self.projection_set_page_with_deadline(tenant, scope, request, deadline)?,
                request.maximum_output_bytes,
                deadline,
            ),
        }
    }

    pub(crate) fn reserve_semantic_page_input(&self, bytes: usize) -> Result<MemoryReservation> {
        self.page_memory()
            .reserve(bytes)
            .map_err(semantic_page::page_memory_error)
    }
    pub(crate) fn encode_derived(
        &self,
        tenant: &str,
        id: &str,
        snapshot: Option<u64>,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let rows = self.with_semantic_state(deadline, |state| {
            semantic_read::derived(state, tenant, id, snapshot, self.page_memory(), deadline)
        })?;
        self.resources.query_wire_memory.encode_bounded(
            &rows,
            semantic_read::MAX_SEMANTIC_READ_RESPONSE_BYTES,
            deadline,
        )
    }
    pub(crate) fn encode_projection_rows(
        &self,
        tenant: &str,
        id: &str,
        generation: Option<u64>,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let rows = self.with_semantic_state(deadline, |state| {
            semantic_read::projection_rows_from_state(
                state,
                tenant,
                id,
                generation,
                self.page_memory(),
                deadline,
            )
        })?;
        self.resources.query_wire_memory.encode_bounded(
            &rows,
            semantic_read::MAX_SEMANTIC_READ_RESPONSE_BYTES,
            deadline,
        )
    }
    pub(crate) fn encode_derived_page(
        &self,
        tenant: &str,
        id: &str,
        scope: &SemanticReadScope,
        request: &SemanticDerivedPageRequest,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let rows =
            self.semantic_derived_page_with_deadline(tenant, id, scope, request, deadline)?;
        self.resources.query_wire_memory.encode_bounded(
            &rows,
            request.maximum_output_bytes,
            deadline,
        )
    }
    pub(crate) fn encode_projection_page(
        &self,
        tenant: &str,
        id: &str,
        scope: &SchemaReadScope,
        request: &ProjectionRowsPageRequest,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let rows = self.projection_rows_page_with_deadline(tenant, id, scope, request, deadline)?;
        self.resources.query_wire_memory.encode_bounded(
            &rows,
            request.maximum_output_bytes,
            deadline,
        )
    }
}
