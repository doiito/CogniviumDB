use std::collections::BTreeSet;
use std::sync::Arc;

use rmcp::model::{JsonObject, Resource, Tool, ToolAnnotations};
use serde::Serialize;
use serde_json::{Map, Value, json};

pub use crate::approval::{DELETION_HOLD_ESTABLISH_TOOL, DELETION_HOLD_RELEASE_TOOL};
pub use crate::memory_feedback_adjudication::{
    MEMORY_FEEDBACK_ADJUDICATE_TOOL, MEMORY_FEEDBACK_ADJUDICATION_GET_TOOL,
    MEMORY_FEEDBACK_ADJUDICATIONS_SEARCH_TOOL,
};
pub use crate::query_audit_read::QUERY_AUDIT_HISTORY_TOOL;
pub use crate::retention_catch_up::{
    RETENTION_CATCH_UP_ACTIVATE_TOOL, RETENTION_CATCH_UP_ADVANCE_TOOL,
    RETENTION_CATCH_UP_CANCEL_TOOL, RETENTION_CATCH_UP_REFRESH_TOOL,
    RETENTION_CATCH_UP_ROLLBACK_TOOL, RETENTION_CATCH_UP_STATUS_TOOL, RETENTION_CATCH_UP_TOOL,
};
pub use crate::retention_read::{
    RETENTION_GENERATION_TOOL, RETENTION_GENERATIONS_TOOL, RETENTION_HEALTH_TOOL,
};
pub use crate::retention_reclamation::{
    RETENTION_DISCARD_FAILED_TOOL, RETENTION_RECLAIM_TOOL, RETENTION_RECLAMATION_PLAN_TOOL,
};
pub use crate::retention_scrub::RETENTION_SCRUB_TOOL;
pub use crate::retention_switch::{RETENTION_ACTIVATE_TOOL, RETENTION_ROLLBACK_TOOL};
pub use crate::retention_write::{
    RETENTION_BUILD_TOOL, RETENTION_FAIL_TOOL, RETENTION_REGISTER_TOOL,
};

pub const MCP_PROTOCOL_REVISION: &str = "2026-07-28";
pub const CAPABILITIES_URI: &str = "cognivium://server/capabilities";
pub const HEALTH_URI: &str = "cognivium://server/health";
pub const TOOL_SCHEMAS_URI: &str = "cognivium://server/tool-schemas";

pub const QUERY_TOOL: &str = "cognivium_query";
pub const GRAPH_RAG_TOOL: &str = "cognivium_graph_rag";
pub const INGEST_TOOL: &str = "cognivium_ingest";
pub const MEMORY_SEARCH_TOOL: &str = "cognivium_memory_search";
pub const MEMORY_UPSERT_TOOL: &str = "cognivium_memory_upsert";
pub const MEMORY_FEEDBACK_SEARCH_TOOL: &str = "cognivium_memory_feedback_search";
pub const MEMORY_FEEDBACK_RECORD_TOOL: &str = "cognivium_memory_feedback_record";
pub const MEMORY_FEEDBACK_REVIEWED_TOOL: &str = "cognivium_memory_feedback_record_reviewed";
pub const MEMORY_CONSOLIDATE_TOOL: &str = "cognivium_memory_consolidate";
pub const SEMANTIC_EXPORT_TOOL: &str = "cognivium_semantic_export";

pub const ALL_TOOLS: &[&str] = &[
    QUERY_TOOL,
    GRAPH_RAG_TOOL,
    INGEST_TOOL,
    MEMORY_SEARCH_TOOL,
    MEMORY_UPSERT_TOOL,
    MEMORY_FEEDBACK_SEARCH_TOOL,
    MEMORY_FEEDBACK_RECORD_TOOL,
    MEMORY_FEEDBACK_REVIEWED_TOOL,
    MEMORY_FEEDBACK_ADJUDICATE_TOOL,
    MEMORY_FEEDBACK_ADJUDICATION_GET_TOOL,
    MEMORY_FEEDBACK_ADJUDICATIONS_SEARCH_TOOL,
    MEMORY_CONSOLIDATE_TOOL,
    SEMANTIC_EXPORT_TOOL,
    QUERY_AUDIT_HISTORY_TOOL,
    RETENTION_GENERATIONS_TOOL,
    RETENTION_GENERATION_TOOL,
    RETENTION_HEALTH_TOOL,
    RETENTION_REGISTER_TOOL,
    RETENTION_BUILD_TOOL,
    RETENTION_FAIL_TOOL,
    RETENTION_ACTIVATE_TOOL,
    RETENTION_ROLLBACK_TOOL,
    RETENTION_SCRUB_TOOL,
    RETENTION_RECLAMATION_PLAN_TOOL,
    RETENTION_RECLAIM_TOOL,
    RETENTION_DISCARD_FAILED_TOOL,
    RETENTION_CATCH_UP_TOOL,
    RETENTION_CATCH_UP_STATUS_TOOL,
    RETENTION_CATCH_UP_ADVANCE_TOOL,
    RETENTION_CATCH_UP_ACTIVATE_TOOL,
    RETENTION_CATCH_UP_ROLLBACK_TOOL,
    RETENTION_CATCH_UP_REFRESH_TOOL,
    RETENTION_CATCH_UP_CANCEL_TOOL,
    DELETION_HOLD_ESTABLISH_TOOL,
    DELETION_HOLD_RELEASE_TOOL,
];

pub const DEFAULT_TOOLS: &[&str] = &[
    QUERY_TOOL,
    GRAPH_RAG_TOOL,
    MEMORY_SEARCH_TOOL,
    MEMORY_FEEDBACK_SEARCH_TOOL,
    SEMANTIC_EXPORT_TOOL,
];

#[derive(Debug, Clone)]
pub struct CapabilityCatalog {
    tools: Vec<Tool>,
    resources: Vec<Resource>,
}

#[derive(Debug, Serialize)]
pub struct CapabilitySnapshot<'a> {
    pub protocol_revision: &'static str,
    pub transport: &'static str,
    pub tools: Vec<&'a str>,
    pub resources: Vec<&'a str>,
}

impl CapabilityCatalog {
    pub fn new(enabled_tools: &BTreeSet<String>) -> Self {
        let tools = tool_definitions()
            .into_iter()
            .filter(|tool| enabled_tools.contains(tool.name.as_ref()))
            .collect();
        let resources = vec![
            Resource::new(CAPABILITIES_URI, "cognivium_capabilities")
                .with_title("CogniviumDB MCP capabilities")
                .with_description("The immutable, enabled MCP capability manifest")
                .with_mime_type("application/json"),
            Resource::new(HEALTH_URI, "cognivium_health")
                .with_title("CogniviumDB readiness")
                .with_description("Live readiness of the bound CogniviumDB origin")
                .with_mime_type("application/json"),
            Resource::new(TOOL_SCHEMAS_URI, "cognivium_tool_schemas")
                .with_title("CogniviumDB MCP tool schemas")
                .with_description("Exact enabled tool definitions and JSON Schemas")
                .with_mime_type("application/json"),
        ];
        Self { tools, resources }
    }

    pub fn tools(&self) -> &[Tool] {
        &self.tools
    }

    pub fn resources(&self) -> &[Resource] {
        &self.resources
    }

    pub fn snapshot(&self) -> CapabilitySnapshot<'_> {
        CapabilitySnapshot {
            protocol_revision: MCP_PROTOCOL_REVISION,
            transport: "stdio",
            tools: self.tools.iter().map(|tool| tool.name.as_ref()).collect(),
            resources: self
                .resources
                .iter()
                .map(|resource| resource.uri.as_str())
                .collect(),
        }
    }

    pub fn contains_tool(&self, name: &str) -> bool {
        self.tools.iter().any(|tool| tool.name == name)
    }

    pub fn schemas_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(&self.tools)
    }
}

fn tool_definitions() -> Vec<Tool> {
    let mut tools = vec![
        read_tool(
            QUERY_TOOL,
            "Execute a bounded CogniviumDB query. Pass the stable /v1/query JSON object as request.",
            request_schema(false),
        ),
        read_tool(
            GRAPH_RAG_TOOL,
            "Run GraphRAG retrieval. max_candidates bounds results; max_index_work bounds shared index work, excluding inference and authority fallback.",
            graph_rag_schema(),
        ),
        write_tool(
            INGEST_TOOL,
            "Ingest external observations. An explicit idempotency_key is required.",
            request_schema(true),
        ),
        read_tool(
            MEMORY_SEARCH_TOOL,
            "Search agent memories with bounded candidate and deadline fields in request.",
            request_schema(false),
        ),
        write_tool(
            MEMORY_UPSERT_TOOL,
            "Create or update agent memory. An explicit idempotency_key is required.",
            request_schema(true),
        ),
        read_tool(
            MEMORY_FEEDBACK_SEARCH_TOOL,
            "Read immutable feedback for one fixed Memory, Claim, Evidence, or QueryAnswer target.",
            request_schema(false),
        ),
        write_tool(
            MEMORY_FEEDBACK_RECORD_TOOL,
            "Record authenticated immutable memory feedback. Subject and authority come from the bound API credential.",
            request_schema(true),
        ),
        write_tool(
            MEMORY_FEEDBACK_REVIEWED_TOOL,
            "Record reviewed immutable memory feedback. The bound API credential must permit memory.manage.",
            request_schema(true),
        ),
        write_tool(
            MEMORY_CONSOLIDATE_TOOL,
            "Explicitly derive a Lesson or reinforce a Procedure from fixed memory versions and all durable feedback.",
            request_schema(true),
        ),
        read_tool(
            SEMANTIC_EXPORT_TOOL,
            "Export a semantic document as compacted JSON-LD or N-Quads with proof metadata.",
            semantic_export_schema(),
        ),
    ];
    tools.extend(crate::memory_feedback_adjudication::definitions());
    tools.extend(crate::retention_read::definitions());
    tools.extend(crate::query_audit_read::definitions());
    tools.extend(crate::retention_write::definitions());
    tools.extend(crate::retention_switch::definitions());
    tools.extend(crate::retention_scrub::definitions());
    tools.extend(crate::retention_reclamation::definitions());
    tools.extend(crate::retention_catch_up::definitions());
    tools.extend(crate::governance::definitions());
    tools
}

fn semantic_export_schema() -> Arc<JsonObject> {
    Arc::new(
        json!({
            "type": "object",
            "properties": {
                "document_id": {"type": "string", "minLength": 1, "maxLength": 4096},
                "format": {
                    "type": "string",
                    "enum": ["compacted_json_ld", "n_quads"],
                    "default": "compacted_json_ld"
                },
                "snapshot_seq": {"type": ["integer", "null"], "minimum": 0},
                "maximum_bytes": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 67108864,
                    "default": 4194304
                },
                "deadline_ms": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 30000,
                    "default": 1000
                }
            },
            "required": ["document_id"],
            "additionalProperties": false
        })
        .as_object()
        .expect("static schema is an object")
        .clone(),
    )
}

fn graph_rag_schema() -> Arc<JsonObject> {
    Arc::new(json!({
        "type": "object",
        "required": ["request"],
        "additionalProperties": false,
        "properties": {
            "request": {
                "type": "object",
                "required": ["query"],
                "additionalProperties": false,
                "properties": {
                    "query": {"type": "string", "minLength": 1, "maxLength": 1048576},
                    "query_vector": {"type": "array", "items": {"type": "number"}, "maxItems": 4096, "default": []},
                    "max_hops": {"type": "integer", "minimum": 0, "maximum": 8, "default": 2},
                    "max_candidates": {"type": "integer", "minimum": 1, "maximum": 100000, "default": 500},
                    "max_index_work": {
                        "type": "integer", "minimum": 1, "maximum": 100000000, "default": 1000000,
                        "description": "Shared provider work across sparse, fulltext, vector and graph indexes. Not a model inference, authority fallback, I/O or whole-request time budget."
                    },
                    "max_evidence": {"type": "integer", "minimum": 0, "maximum": 10000, "default": 30},
                    "valid_time": {"type": ["integer", "null"]},
                    "snapshot_seq": {"type": ["integer", "null"], "minimum": 0},
                    "mode": {"type": "string", "enum": ["strict", "best_effort"], "default": "strict"}
                }
            }
        }
    }).as_object().expect("static retrieval schema is an object").clone())
}

fn request_schema(idempotent_write: bool) -> Arc<JsonObject> {
    let mut properties = Map::new();
    properties.insert(
        "request".to_owned(),
        json!({
            "type": "object",
            "description": "Stable CogniviumDB API request object"
        }),
    );
    let mut required = vec![Value::String("request".to_owned())];
    if idempotent_write {
        properties.insert(
            "idempotency_key".to_owned(),
            json!({
                "type": "string",
                "minLength": 1,
                "maxLength": 512,
                "description": "Caller-generated stable retry key"
            }),
        );
        required.insert(0, Value::String("idempotency_key".to_owned()));
    }
    Arc::new(
        json!({
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": false
        })
        .as_object()
        .expect("static schema is an object")
        .clone(),
    )
}

fn output_schema() -> Arc<JsonObject> {
    Arc::new(
        json!({"type": ["object", "array"]})
            .as_object()
            .expect("static schema is an object")
            .clone(),
    )
}

pub(crate) fn read_tool(
    name: &'static str,
    description: &'static str,
    schema: Arc<JsonObject>,
) -> Tool {
    Tool::new(name, description, schema)
        .with_raw_output_schema(output_schema())
        .with_annotations(
            ToolAnnotations::new()
                .read_only(true)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        )
}

pub(crate) fn write_tool(
    name: &'static str,
    description: &'static str,
    schema: Arc<JsonObject>,
) -> Tool {
    Tool::new(name, description, schema)
        .with_raw_output_schema(output_schema())
        .with_annotations(
            ToolAnnotations::new()
                .read_only(false)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graph_rag_schema_separates_results_from_index_work() {
        let schema = graph_rag_schema();
        let properties = &schema["properties"]["request"]["properties"];
        assert_eq!(properties["max_candidates"]["default"], 500);
        assert_eq!(properties["max_index_work"]["default"], 1_000_000);
        assert_eq!(properties["max_index_work"]["minimum"], 1);
        assert_eq!(properties["max_index_work"]["maximum"], 100_000_000);
        assert_eq!(
            schema["properties"]["request"]["required"],
            json!(["query"])
        );
    }

    #[test]
    fn default_catalog_is_read_only_and_schema_is_closed() {
        let enabled = DEFAULT_TOOLS.iter().map(ToString::to_string).collect();
        let catalog = CapabilityCatalog::new(&enabled);
        assert_eq!(catalog.tools.len(), DEFAULT_TOOLS.len());
        assert!(catalog.tools.iter().all(|tool| {
            tool.annotations
                .as_ref()
                .and_then(|annotations| annotations.read_only_hint)
                == Some(true)
        }));
        assert!(catalog.tools.iter().all(|tool| {
            tool.input_schema.get("additionalProperties") == Some(&Value::Bool(false))
        }));
    }

    #[test]
    fn write_tools_require_idempotency_key() {
        let enabled = ALL_TOOLS.iter().map(ToString::to_string).collect();
        let catalog = CapabilityCatalog::new(&enabled);
        for name in [
            INGEST_TOOL,
            MEMORY_UPSERT_TOOL,
            MEMORY_FEEDBACK_RECORD_TOOL,
            MEMORY_FEEDBACK_REVIEWED_TOOL,
            MEMORY_FEEDBACK_ADJUDICATE_TOOL,
            MEMORY_CONSOLIDATE_TOOL,
        ] {
            let tool = catalog.tools.iter().find(|tool| tool.name == name).unwrap();
            let required = tool.input_schema["required"].as_array().unwrap();
            assert!(required.contains(&Value::String("idempotency_key".into())));
        }
    }
}
