use std::fmt;

use cognivium_client::{Client, ClientError, SemanticExport, SemanticExportOptions};
use cognivium_credentials::BearerCredential;
use serde_json::Value;

mod retention_catch_up;
mod retention_reclamation;
mod retention_scrub;
mod retention_switch;

#[derive(Clone)]
pub struct CogniviumAdapter {
    client: Client,
}

impl fmt::Debug for CogniviumAdapter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CogniviumAdapter")
            .finish_non_exhaustive()
    }
}

impl CogniviumAdapter {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    pub async fn register_retention_generation(
        &self,
        key: String,
        request: &cognivium_client::RetentionRegisterRequest,
    ) -> Result<cognivium_client::RetentionWriteResponse, ClientError> {
        self.client
            .register_retention_generation(key, request)
            .await
    }

    pub async fn build_retention_generation(
        &self,
        generation: u64,
        key: String,
        request: &cognivium_client::RetentionBuildRequest,
    ) -> Result<cognivium_client::RetentionWriteResponse, ClientError> {
        self.client
            .build_retention_generation(generation, key, request)
            .await
    }

    pub async fn fail_retention_generation(
        &self,
        generation: u64,
        key: String,
        request: &cognivium_client::RetentionFailRequest,
    ) -> Result<cognivium_client::RetentionWriteResponse, ClientError> {
        self.client
            .fail_retention_generation(generation, key, request)
            .await
    }

    pub async fn retention_generations(
        &self,
        request: &cognivium_client::RetentionGenerationsRequest,
    ) -> Result<cognivium_client::RetentionGenerationsResponse, ClientError> {
        self.client.retention_generations(request).await
    }

    pub async fn retention_generation(
        &self,
        generation: u64,
        request: cognivium_client::RetentionReadRequest,
    ) -> Result<cognivium_client::RetentionGenerationMetadata, ClientError> {
        self.client.retention_generation(generation, request).await
    }

    pub async fn retention_health(
        &self,
        request: cognivium_client::RetentionReadRequest,
    ) -> Result<cognivium_client::RetentionHealthResponse, ClientError> {
        self.client.retention_health(request).await
    }

    pub async fn query_audit_history(
        &self,
        request: &cognivium_client::QueryAuditReadRequest,
        expected_tenant: &str,
    ) -> Result<cognivium_client::QueryAuditReadPage, ClientError> {
        self.client
            .query_audit_history(request, expected_tenant)
            .await
    }

    pub async fn query(&self, request: &Value) -> Result<Value, ClientError> {
        self.client.query(request).await
    }

    pub async fn readiness(&self) -> Result<Value, ClientError> {
        self.client.readiness().await
    }

    pub async fn graph_rag(&self, request: &Value) -> Result<Value, ClientError> {
        self.client.graph_rag(request).await
    }

    pub async fn ingest(
        &self,
        idempotency_key: String,
        request: &Value,
    ) -> Result<Value, ClientError> {
        self.client.ingest(idempotency_key, request).await
    }

    pub async fn search_memories(&self, request: &Value) -> Result<Value, ClientError> {
        self.client.search_memories(request).await
    }

    pub async fn upsert_memory(
        &self,
        idempotency_key: String,
        request: &Value,
    ) -> Result<Value, ClientError> {
        self.client.upsert_memory(idempotency_key, request).await
    }

    pub async fn search_memory_feedback(&self, request: &Value) -> Result<Value, ClientError> {
        self.client.search_memory_feedback(request).await
    }

    pub async fn record_memory_feedback(
        &self,
        idempotency_key: String,
        request: &Value,
    ) -> Result<Value, ClientError> {
        self.client
            .record_memory_feedback(idempotency_key, request)
            .await
    }

    pub async fn record_reviewed_memory_feedback(
        &self,
        idempotency_key: String,
        request: &Value,
    ) -> Result<Value, ClientError> {
        self.client
            .record_reviewed_memory_feedback(idempotency_key, request)
            .await
    }

    pub async fn adjudicate_memory_feedback(
        &self,
        feedback_id: &str,
        idempotency_key: String,
        request: &Value,
    ) -> Result<Value, ClientError> {
        self.client
            .adjudicate_memory_feedback(feedback_id, idempotency_key, request)
            .await
    }

    pub async fn get_memory_feedback_adjudication(
        &self,
        feedback_id: &str,
    ) -> Result<Value, ClientError> {
        self.client
            .get_memory_feedback_adjudication(feedback_id)
            .await
    }

    pub async fn search_memory_feedback_adjudications(
        &self,
        feedback_id: &str,
        request: &Value,
    ) -> Result<Value, ClientError> {
        self.client
            .search_memory_feedback_adjudications(feedback_id, request)
            .await
    }

    pub async fn consolidate_memory(
        &self,
        idempotency_key: String,
        request: &Value,
    ) -> Result<Value, ClientError> {
        self.client
            .consolidate_memory(idempotency_key, request)
            .await
    }

    pub async fn semantic_export(
        &self,
        document_id: &str,
        options: &SemanticExportOptions,
    ) -> Result<SemanticExport, ClientError> {
        self.client.semantic_export(document_id, options).await
    }

    pub async fn establish_deletion_hold(
        &self,
        deletion_id: &str,
        approval: &BearerCredential,
        request: &Value,
    ) -> Result<Value, ClientError> {
        self.client
            .establish_deletion_hold(deletion_id, approval.expose().to_owned(), request)
            .await
    }

    pub async fn release_deletion_hold(
        &self,
        deletion_id: &str,
        approval: &BearerCredential,
        request: &Value,
    ) -> Result<Value, ClientError> {
        self.client
            .release_deletion_hold(deletion_id, approval.expose().to_owned(), request)
            .await
    }
}
