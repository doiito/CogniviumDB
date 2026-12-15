use std::time::Duration;

use cognivium_common::{Deadline, StableError};

use super::*;

impl Database {
    pub fn process_semantic_document(
        &self,
        tenant: &str,
        request: &SemanticProcessRequest,
    ) -> Result<SemanticProcessResponse> {
        let deadline = request_deadline(tenant, request)?;
        self.process_semantic_document_with_deadline(tenant, request, deadline)
    }

    pub(super) fn process_semantic_document_with_deadline(
        &self,
        tenant: &str,
        request: &SemanticProcessRequest,
        deadline: Deadline,
    ) -> Result<SemanticProcessResponse> {
        deadline.check().map_err(process_error)?;
        let state = self.state.read().map_err(lock_error)?;
        deadline.check().map_err(process_error)?;
        let context = state
            .semantic
            .contexts
            .get(&(tenant.to_owned(), request.context_hash.clone()))
            .filter(|context| context.active)
            .ok_or(Error::NotFound)?;
        let limits = SemanticLimits::default();
        let memory = self.resource_governor.retained_memory();
        let context_plan = cognivium_semantic::plan_registered_context_compilation(
            &context.document,
            limits,
            deadline,
            &context.processing_profile,
            memory,
        )
        .map_err(process_error)?;
        let bounded_context = context_plan
            .execute(&context.document, limits, deadline, memory)
            .map_err(process_error)?;
        let profile =
            semantic::validate_compiled_context_record(context, bounded_context.context())?;
        let processing_plan = cognivium_semantic::plan_document_processing_for_profile(
            &request.document,
            bounded_context.context(),
            limits,
            deadline,
            profile,
        )
        .map_err(process_error)?;
        let encoded_upper_bytes = processing_plan.encoded_upper_bytes();
        let processed = processing_plan
            .execute(
                &request.document,
                bounded_context.context(),
                limits,
                deadline,
                memory,
            )
            .map_err(process_error)?;
        deadline.check().map_err(process_error)?;
        drop(bounded_context);
        Ok(SemanticProcessResponse::new(processed, encoded_upper_bytes))
    }
}

pub(super) fn request_deadline(tenant: &str, request: &SemanticProcessRequest) -> Result<Deadline> {
    if tenant.trim().is_empty() {
        return Err(Error::Unauthorized);
    }
    semantic::validate_semantic_deadline(request.deadline_ms)?;
    Ok(Deadline::after(Duration::from_millis(request.deadline_ms)))
}

fn process_error(error: StableError) -> Error {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" => Error::DeadlineExceeded,
        "CONTEXT_MEMORY" | "SEMANTIC_MEMORY" => Error::Backpressure {
            code: error.code,
            message: error.message,
        },
        "CONTEXT_MEMORY_PLAN" | "SEMANTIC_MEMORY_PLAN" => corrupt_message(format!(
            "semantic process memory proof failed ({}): {}",
            error.code, error.message
        )),
        _ => semantic_error(error),
    }
}
