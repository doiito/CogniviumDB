use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use cognivium_client::{
    ClientError, GrpcStatus, SemanticExportFormat, SemanticExportOptions, TransportFailure,
};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, Implementation, ListResourcesResult,
    ListToolsResult, PaginatedRequestParams, ProtocolVersion, ReadResourceRequestParams,
    ReadResourceResponse, ReadResourceResult, ResourceContents, ServerCapabilities, ServerConfig,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::adapter::CogniviumAdapter;
use crate::admission::RequestGovernor;
use crate::approval::{
    ApprovalBroker, ApprovalError, ApprovalErrorKind, DELETION_HOLD_ESTABLISH_TOOL,
    DELETION_HOLD_RELEASE_TOOL,
};
use crate::audit::AuditSpan;
use crate::capabilities::{
    CAPABILITIES_URI, CapabilityCatalog, GRAPH_RAG_TOOL, HEALTH_URI, INGEST_TOOL,
    MEMORY_CONSOLIDATE_TOOL, MEMORY_FEEDBACK_RECORD_TOOL, MEMORY_FEEDBACK_REVIEWED_TOOL,
    MEMORY_FEEDBACK_SEARCH_TOOL, MEMORY_SEARCH_TOOL, MEMORY_UPSERT_TOOL, QUERY_AUDIT_HISTORY_TOOL,
    QUERY_TOOL, RETENTION_ACTIVATE_TOOL, RETENTION_BUILD_TOOL, RETENTION_FAIL_TOOL,
    RETENTION_GENERATION_TOOL, RETENTION_GENERATIONS_TOOL, RETENTION_HEALTH_TOOL,
    RETENTION_REGISTER_TOOL, RETENTION_ROLLBACK_TOOL, RETENTION_SCRUB_TOOL, SEMANTIC_EXPORT_TOOL,
    TOOL_SCHEMAS_URI,
};
use crate::capabilities::{
    RETENTION_DISCARD_FAILED_TOOL, RETENTION_RECLAIM_TOOL, RETENTION_RECLAMATION_PLAN_TOOL,
};
use crate::config::McpConfig;
use crate::lifetime::ConnectionLifetime;
use crate::validation::{request_object, validate_json};

#[derive(Debug, Clone)]
pub struct CogniviumMcpServer {
    adapter: CogniviumAdapter,
    catalog: Arc<CapabilityCatalog>,
    request_timeout: Duration,
    eof_drain_timeout: Duration,
    max_result_bytes: usize,
    max_json_depth: usize,
    max_json_nodes: usize,
    governor: RequestGovernor,
    approval_broker: ApprovalBroker,
    connection: ConnectionLifetime,
}

#[derive(Debug)]
enum ToolOperationError {
    Client(ClientError),
    Approval(ApprovalError),
}

impl From<ClientError> for ToolOperationError {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArguments {
    request: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteArguments {
    idempotency_key: String,
    request: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SemanticExportArguments {
    document_id: String,
    #[serde(default)]
    format: SemanticExportFormat,
    #[serde(default)]
    snapshot_seq: Option<u64>,
    #[serde(default = "default_semantic_maximum_bytes")]
    maximum_bytes: usize,
    #[serde(default = "default_semantic_deadline_ms")]
    deadline_ms: u64,
}

const fn default_semantic_maximum_bytes() -> usize {
    4 * 1024 * 1024
}

const fn default_semantic_deadline_ms() -> u64 {
    1_000
}

impl CogniviumMcpServer {
    pub fn new(adapter: CogniviumAdapter, config: &McpConfig) -> Self {
        Self {
            adapter,
            catalog: Arc::new(CapabilityCatalog::new(&config.enabled_tools)),
            request_timeout: config.request_timeout,
            eof_drain_timeout: config.eof_drain_timeout,
            max_result_bytes: config.max_result_bytes,
            max_json_depth: config.max_json_depth,
            max_json_nodes: config.max_json_nodes,
            governor: RequestGovernor::new(config.max_concurrent_requests),
            approval_broker: config.approval_broker.clone(),
            connection: ConnectionLifetime::default(),
        }
    }

    pub fn catalog(&self) -> &CapabilityCatalog {
        &self.catalog
    }

    pub fn connection_lifetime(&self) -> ConnectionLifetime {
        self.connection.clone()
    }

    async fn dispatch_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let audit = AuditSpan::start(request.name.as_ref());
        if !self.catalog.contains_tool(request.name.as_ref()) {
            audit.finish("disabled", 0);
            return Err(ErrorData::invalid_params("tool is not enabled", None));
        }
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        let _permit = match self.governor.try_admit() {
            Ok(permit) => permit,
            Err(_) => {
                audit.finish("busy", 0);
                return Ok(tool_error("SERVER_BUSY", true, None));
            }
        };
        if let Err(error) = validate_json(&arguments, self.max_json_depth, self.max_json_nodes) {
            audit.finish("invalid", 0);
            return Err(ErrorData::invalid_params(error.to_string(), None));
        }

        let operation = async {
            if matches!(
                request.name.as_ref(),
                DELETION_HOLD_ESTABLISH_TOOL | DELETION_HOLD_RELEASE_TOOL
            ) {
                return crate::governance::dispatch(
                    &self.adapter,
                    &self.approval_broker,
                    request.name.as_ref(),
                    arguments,
                )
                .await
                .map_err(|error| match error {
                    crate::governance::GovernanceDispatchError::Approval(error) => {
                        ToolOperationError::Approval(error)
                    }
                    crate::governance::GovernanceDispatchError::Client(error) => {
                        ToolOperationError::Client(error)
                    }
                });
            }
            let result: Result<Value, ClientError> = match request.name.as_ref() {
                crate::capabilities::RETENTION_CATCH_UP_TOOL
                | crate::capabilities::RETENTION_CATCH_UP_STATUS_TOOL
                | crate::capabilities::RETENTION_CATCH_UP_ADVANCE_TOOL
                | crate::capabilities::RETENTION_CATCH_UP_ACTIVATE_TOOL
                | crate::capabilities::RETENTION_CATCH_UP_ROLLBACK_TOOL
                | crate::capabilities::RETENTION_CATCH_UP_REFRESH_TOOL
                | crate::capabilities::RETENTION_CATCH_UP_CANCEL_TOOL => {
                    crate::retention_catch_up::dispatch(
                        &self.adapter,
                        request.name.as_ref(),
                        arguments,
                    )
                    .await
                }
                RETENTION_ACTIVATE_TOOL | RETENTION_ROLLBACK_TOOL => {
                    crate::retention_switch::dispatch(
                        &self.adapter,
                        request.name.as_ref(),
                        arguments,
                    )
                    .await
                }
                RETENTION_SCRUB_TOOL => {
                    crate::retention_scrub::dispatch(&self.adapter, arguments).await
                }
                RETENTION_RECLAMATION_PLAN_TOOL
                | RETENTION_RECLAIM_TOOL
                | RETENTION_DISCARD_FAILED_TOOL => {
                    crate::retention_reclamation::dispatch(
                        &self.adapter,
                        request.name.as_ref(),
                        arguments,
                    )
                    .await
                }
                RETENTION_GENERATIONS_TOOL | RETENTION_GENERATION_TOOL | RETENTION_HEALTH_TOOL => {
                    crate::retention_read::dispatch(&self.adapter, request.name.as_ref(), arguments)
                        .await
                }
                QUERY_AUDIT_HISTORY_TOOL => {
                    crate::query_audit_read::dispatch(&self.adapter, arguments).await
                }
                crate::memory_feedback_adjudication::MEMORY_FEEDBACK_ADJUDICATE_TOOL
                | crate::memory_feedback_adjudication::MEMORY_FEEDBACK_ADJUDICATION_GET_TOOL
                | crate::memory_feedback_adjudication::MEMORY_FEEDBACK_ADJUDICATIONS_SEARCH_TOOL => {
                    crate::memory_feedback_adjudication::dispatch(
                        &self.adapter,
                        request.name.as_ref(),
                        arguments,
                    )
                    .await
                }
                RETENTION_REGISTER_TOOL | RETENTION_BUILD_TOOL | RETENTION_FAIL_TOOL => {
                    crate::retention_write::dispatch(
                        &self.adapter,
                        request.name.as_ref(),
                        arguments,
                    )
                    .await
                }
                QUERY_TOOL => {
                    let args = decode_read(arguments)?;
                    self.adapter.query(&args.request).await
                }
                GRAPH_RAG_TOOL => {
                    let args = decode_read(arguments)?;
                    self.adapter.graph_rag(&args.request).await
                }
                MEMORY_SEARCH_TOOL => {
                    let args = decode_read(arguments)?;
                    self.adapter.search_memories(&args.request).await
                }
                MEMORY_FEEDBACK_SEARCH_TOOL => {
                    let args = decode_read(arguments)?;
                    self.adapter.search_memory_feedback(&args.request).await
                }
                INGEST_TOOL => {
                    let args = decode_write(arguments)?;
                    self.adapter
                        .ingest(args.idempotency_key, &args.request)
                        .await
                }
                MEMORY_UPSERT_TOOL => {
                    let args = decode_write(arguments)?;
                    self.adapter
                        .upsert_memory(args.idempotency_key, &args.request)
                        .await
                }
                MEMORY_FEEDBACK_RECORD_TOOL => {
                    let args = decode_write(arguments)?;
                    self.adapter
                        .record_memory_feedback(args.idempotency_key, &args.request)
                        .await
                }
                MEMORY_FEEDBACK_REVIEWED_TOOL => {
                    let args = decode_write(arguments)?;
                    self.adapter
                        .record_reviewed_memory_feedback(args.idempotency_key, &args.request)
                        .await
                }
                MEMORY_CONSOLIDATE_TOOL => {
                    let args = decode_write(arguments)?;
                    self.adapter
                        .consolidate_memory(args.idempotency_key, &args.request)
                        .await
                }
                SEMANTIC_EXPORT_TOOL => {
                    let args: SemanticExportArguments =
                        serde_json::from_value(arguments).map_err(|error| {
                            ClientError::InvalidRequest(format!("invalid tool arguments: {error}"))
                        })?;
                    let export = self
                        .adapter
                        .semantic_export(
                            &args.document_id,
                            &SemanticExportOptions {
                                format: args.format,
                                snapshot_seq: args.snapshot_seq,
                                maximum_bytes: args.maximum_bytes,
                                deadline_ms: args.deadline_ms,
                            },
                        )
                        .await?;
                    let content = String::from_utf8(export.content).map_err(|_| {
                        ClientError::Protocol("semantic export is not valid UTF-8".into())
                    })?;
                    Ok(json!({
                        "media_type": export.media_type,
                        "content": content,
                        "profile": export.profile,
                        "dataset_digest": export.dataset_digest,
                        "content_digest": export.content_digest,
                        "context_hash": export.context_hash,
                        "document_version": export.document_version,
                        "snapshot_seq": export.snapshot_seq,
                        "context_generation": export.context_generation,
                        "trace_id": export.trace_id,
                    }))
                }
                _ => unreachable!("catalog membership checked before dispatch"),
            };
            result.map_err(ToolOperationError::Client)
        };

        let outcome = tokio::select! {
            () = self.connection.cancelled_after_input_closed(self.eof_drain_timeout) => {
                audit.finish("disconnected", 0);
                return Ok(tool_error("CANCELLED", false, None));
            }
            () = context.ct.cancelled() => {
                audit.finish("cancelled", 0);
                return Ok(tool_error("CANCELLED", false, None));
            }
            result = tokio::time::timeout(self.request_timeout, operation) => result,
        };
        let value = match outcome {
            Err(_) => {
                audit.finish("timeout", 0);
                return Ok(tool_error("DEADLINE_EXCEEDED", true, None));
            }
            Ok(Err(ToolOperationError::Client(error))) => {
                let mut result = client_error_result(&error);
                if request.name == RETENTION_BUILD_TOOL {
                    result = crate::retention_write::decorate_error(result, &error);
                }
                let bytes = serde_json::to_vec(&result).map_or(0, |value| value.len());
                if bytes > self.max_result_bytes {
                    audit.finish("error_result_too_large", bytes);
                    return Ok(tool_error("RESULT_TOO_LARGE", true, None));
                }
                audit.finish("error", bytes);
                return Ok(result);
            }
            Ok(Err(ToolOperationError::Approval(error))) => {
                let (code, retryable, status) = approval_error_contract(error.kind());
                let result = tool_error(code, retryable, None);
                let bytes = serde_json::to_vec(&result).map_or(0, |value| value.len());
                audit.finish(status, bytes);
                return Ok(result);
            }
            Ok(Ok(value)) => value,
        };
        let result = CallToolResult::structured(value);
        let encoded_bytes = serde_json::to_vec(&result)
            .map_err(|_| ErrorData::internal_error("failed to encode tool result", None))?
            .len();
        if encoded_bytes > self.max_result_bytes {
            audit.finish("result_too_large", encoded_bytes);
            return Ok(tool_error("RESULT_TOO_LARGE", true, None));
        }
        audit.finish("ok", encoded_bytes);
        Ok(result)
    }
}

fn approval_error_contract(kind: ApprovalErrorKind) -> (&'static str, bool, &'static str) {
    match kind {
        ApprovalErrorKind::InvalidRequest => ("INVALID_REQUEST", false, "invalid"),
        ApprovalErrorKind::Denied => ("APPROVAL_DENIED", false, "approval_denied"),
        ApprovalErrorKind::Busy => ("APPROVAL_BUSY", true, "approval_busy"),
        ApprovalErrorKind::Unavailable => ("APPROVAL_UNAVAILABLE", true, "approval_unavailable"),
    }
}

impl ServerHandler for CogniviumMcpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_resources()
                .enable_tools()
                .build(),
        )
        .with_protocol_version(ProtocolVersion::V_2026_07_28)
        .with_server_info(
            Implementation::new("cognivium-mcp", env!("CARGO_PKG_VERSION"))
                .with_title("CogniviumDB MCP Server")
                .with_description("Bounded stdio tools and resources for CogniviumDB"),
        )
        .with_instructions(
            "Use read-only tools by default. Mutating tools require an explicit caller-generated idempotency_key.",
        )
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Owned(vec![ProtocolVersion::V_2026_07_28])
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        reject_cursor(request.as_ref())?;
        Ok(ListToolsResult::with_all_items(
            self.catalog.tools().to_vec(),
        ))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        self.dispatch_tool(request, context).await.map(Into::into)
    }

    async fn list_resources(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        reject_cursor(request.as_ref())?;
        Ok(ListResourcesResult::with_all_items(
            self.catalog.resources().to_vec(),
        ))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let text = match request.uri.as_str() {
            CAPABILITIES_URI => serde_json::to_string_pretty(&self.catalog.snapshot())
                .map_err(|_| ErrorData::internal_error("failed to encode resource", None))?,
            TOOL_SCHEMAS_URI => self
                .catalog
                .schemas_json()
                .map_err(|_| ErrorData::internal_error("failed to encode resource", None))?,
            HEALTH_URI => {
                let _permit = self
                    .governor
                    .try_admit()
                    .map_err(|_| ErrorData::internal_error("server is busy", None))?;
                let result = tokio::select! {
                    () = self.connection.cancelled_after_input_closed(self.eof_drain_timeout) => {
                        return Err(ErrorData::internal_error("connection closed", None));
                    }
                    () = context.ct.cancelled() => {
                        return Err(ErrorData::internal_error("resource read cancelled", None));
                    }
                    result = tokio::time::timeout(self.request_timeout, async {
                        self.adapter.readiness().await
                    }) => result,
                };
                let value = result
                    .map_err(|_| ErrorData::internal_error("readiness deadline exceeded", None))?
                    .map_err(|_| ErrorData::internal_error("readiness check failed", None))?;
                serde_json::to_string_pretty(&value)
                    .map_err(|_| ErrorData::internal_error("failed to encode resource", None))?
            }
            _ => {
                return Err(ErrorData::resource_not_found(
                    "resource is not enabled",
                    None,
                ));
            }
        };
        Ok(ReadResourceResult::new(vec![
            ResourceContents::text(text, request.uri).with_mime_type("application/json"),
        ])
        .into())
    }
}

fn reject_cursor(request: Option<&PaginatedRequestParams>) -> Result<(), ErrorData> {
    if request
        .and_then(|request| request.cursor.as_ref())
        .is_some()
    {
        Err(ErrorData::invalid_params(
            "this bounded catalog does not accept a cursor",
            None,
        ))
    } else {
        Ok(())
    }
}

fn decode_read(value: Value) -> Result<ReadArguments, ClientError> {
    let mut args: ReadArguments = serde_json::from_value(value)
        .map_err(|error| ClientError::InvalidRequest(format!("invalid tool arguments: {error}")))?;
    args.request = request_object(args.request)
        .map_err(|error| ClientError::InvalidRequest(error.to_string()))?;
    Ok(args)
}

fn decode_write(value: Value) -> Result<WriteArguments, ClientError> {
    let mut args: WriteArguments = serde_json::from_value(value)
        .map_err(|error| ClientError::InvalidRequest(format!("invalid tool arguments: {error}")))?;
    args.request = request_object(args.request)
        .map_err(|error| ClientError::InvalidRequest(error.to_string()))?;
    Ok(args)
}

fn client_error_result(error: &ClientError) -> CallToolResult {
    match error {
        ClientError::Server(server) => {
            tool_error(&server.code, server.retryable, non_empty(&server.trace_id))
        }
        ClientError::Transport { kind, .. } => tool_error(
            match kind {
                TransportFailure::Timeout => "UPSTREAM_TIMEOUT",
                TransportFailure::Connect => "UPSTREAM_UNAVAILABLE",
                TransportFailure::RequestOrResponse => "UPSTREAM_TRANSPORT",
            },
            true,
            None,
        ),
        ClientError::Cancelled => tool_error("CANCELLED", false, None),
        ClientError::DeadlineExceeded => tool_error("DEADLINE_EXCEEDED", true, None),
        ClientError::GrpcServer(server) => tool_error(
            server
                .resource_code()
                .unwrap_or_else(|| grpc_status_code(server.status())),
            server.retryable(),
            None,
        ),
        ClientError::InvalidRequest(_) | ClientError::Json(_) => {
            tool_error("INVALID_REQUEST", false, None)
        }
        ClientError::RequestTooLarge { .. } => tool_error("REQUEST_TOO_LARGE", false, None),
        ClientError::ResponseTooLarge { .. } => tool_error("RESULT_TOO_LARGE", true, None),
        ClientError::Configuration(_) | ClientError::Protocol(_) => {
            tool_error("UPSTREAM_PROTOCOL", false, None)
        }
    }
}

const fn grpc_status_code(status: GrpcStatus) -> &'static str {
    match status {
        GrpcStatus::Cancelled => "CANCELLED",
        GrpcStatus::Unknown => "UNKNOWN",
        GrpcStatus::InvalidArgument => "INVALID_ARGUMENT",
        GrpcStatus::DeadlineExceeded => "DEADLINE_EXCEEDED",
        GrpcStatus::NotFound => "NOT_FOUND",
        GrpcStatus::AlreadyExists => "ALREADY_EXISTS",
        GrpcStatus::PermissionDenied => "PERMISSION_DENIED",
        GrpcStatus::ResourceExhausted => "RESOURCE_EXHAUSTED",
        GrpcStatus::FailedPrecondition => "FAILED_PRECONDITION",
        GrpcStatus::Aborted => "ABORTED",
        GrpcStatus::OutOfRange => "OUT_OF_RANGE",
        GrpcStatus::Unimplemented => "UNIMPLEMENTED",
        GrpcStatus::Internal => "INTERNAL",
        GrpcStatus::Unavailable => "UNAVAILABLE",
        GrpcStatus::DataLoss => "DATA_LOSS",
        GrpcStatus::Unauthenticated => "UNAUTHENTICATED",
    }
}

fn non_empty(value: &str) -> Option<&str> {
    (!value.is_empty()).then_some(value)
}

fn tool_error(code: &str, retryable: bool, trace_id: Option<&str>) -> CallToolResult {
    let mut error = Map::new();
    error.insert("code".into(), Value::String(code.to_owned()));
    error.insert("retryable".into(), Value::Bool(retryable));
    error.insert(
        "message".into(),
        Value::String("CogniviumDB tool request failed".into()),
    );
    if let Some(trace_id) = trace_id {
        error.insert("trace_id".into(), Value::String(trace_id.to_owned()));
    }
    CallToolResult::structured_error(json!({"error": error}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_errors_do_not_expose_server_message_or_raw_body() {
        let error = ClientError::Server(Box::new(cognivium_client::ServerError {
            status: 503,
            code: "BUSY".into(),
            retryable: true,
            message: "secret database detail".into(),
            trace_id: "trace-1".into(),
            details: Default::default(),
            raw_body: b"sensitive body".to_vec(),
        }));
        let encoded = serde_json::to_string(&client_error_result(&error)).unwrap();
        assert!(encoded.contains("BUSY"));
        assert!(encoded.contains("trace-1"));
        assert!(!encoded.contains("secret database detail"));
        assert!(!encoded.contains("sensitive body"));
    }

    #[test]
    fn cancellation_deadline_and_grpc_statuses_have_stable_low_cardinality_codes() {
        let cancelled =
            serde_json::to_string(&client_error_result(&ClientError::Cancelled)).unwrap();
        assert!(cancelled.contains("CANCELLED"));
        let deadline =
            serde_json::to_string(&client_error_result(&ClientError::DeadlineExceeded)).unwrap();
        assert!(deadline.contains("DEADLINE_EXCEEDED"));

        let statuses = [
            (GrpcStatus::Cancelled, "CANCELLED"),
            (GrpcStatus::InvalidArgument, "INVALID_ARGUMENT"),
            (GrpcStatus::ResourceExhausted, "RESOURCE_EXHAUSTED"),
            (GrpcStatus::Unavailable, "UNAVAILABLE"),
            (GrpcStatus::Unauthenticated, "UNAUTHENTICATED"),
        ];
        for (status, expected) in statuses {
            assert_eq!(grpc_status_code(status), expected);
        }
    }
}
