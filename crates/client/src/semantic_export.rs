use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Client, ClientError, Endpoint, RequestOptions};

const DEFAULT_MAXIMUM_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_DEADLINE_MS: u64 = 1_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SemanticExportFormat {
    #[default]
    CompactedJsonLd,
    NQuads,
}

impl SemanticExportFormat {
    const fn as_str(self) -> &'static str {
        match self {
            Self::CompactedJsonLd => "compacted_json_ld",
            Self::NQuads => "n_quads",
        }
    }
}

#[derive(Debug, Clone)]
pub struct SemanticExportOptions {
    pub format: SemanticExportFormat,
    pub snapshot_seq: Option<u64>,
    pub maximum_bytes: usize,
    pub deadline_ms: u64,
}

impl Default for SemanticExportOptions {
    fn default() -> Self {
        Self {
            format: SemanticExportFormat::default(),
            snapshot_seq: None,
            maximum_bytes: DEFAULT_MAXIMUM_BYTES,
            deadline_ms: DEFAULT_DEADLINE_MS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemanticExport {
    pub media_type: String,
    pub content: Vec<u8>,
    pub profile: String,
    pub dataset_digest: String,
    pub content_digest: String,
    pub context_hash: String,
    pub document_version: u64,
    pub snapshot_seq: u64,
    pub context_generation: u64,
    pub trace_id: Option<String>,
}

impl Client {
    pub async fn semantic_export(
        &self,
        document_id: &str,
        options: &SemanticExportOptions,
    ) -> Result<SemanticExport, ClientError> {
        let endpoint = Endpoint::semantic_export(
            document_id,
            options.format.as_str(),
            options.snapshot_seq,
            options.maximum_bytes,
            options.deadline_ms,
        )?;
        let response = self
            .execute_binary(&endpoint, RequestOptions::default())
            .await?;
        let media_type = media_type(required(&response, "content-type")?);
        if !matches!(media_type, "application/ld+json" | "application/n-quads") {
            return Err(ClientError::Protocol(
                "semantic export has an unsupported media type".into(),
            ));
        }
        let declared = parse_u64(required(&response, "content-length")?, "content-length")?;
        if declared != response.body.len() as u64 {
            return Err(ClientError::Protocol(
                "semantic export content-length does not match the body".into(),
            ));
        }
        if response.body.len() > options.maximum_bytes {
            return Err(ClientError::ResponseTooLarge {
                limit: options.maximum_bytes,
            });
        }
        let trace_id = response.header("x-request-id").map(ToOwned::to_owned);
        let headers = response.headers();
        Ok(SemanticExport {
            media_type: media_type.to_owned(),
            content: response.body.clone(),
            profile: proof(headers, "x-cognivium-export-profile")?,
            dataset_digest: proof(headers, "x-cognivium-dataset-digest")?,
            content_digest: proof(headers, "x-cognivium-content-digest")?,
            context_hash: proof(headers, "x-cognivium-context-hash")?,
            document_version: proof_u64(headers, "x-cognivium-document-version")?,
            snapshot_seq: proof_u64(headers, "x-cognivium-snapshot-seq")?,
            context_generation: proof_u64(headers, "x-cognivium-context-generation")?,
            trace_id,
        })
    }
}

fn required<'a>(
    response: &'a crate::TransportResponse,
    name: &str,
) -> Result<&'a str, ClientError> {
    response
        .header(name)
        .ok_or_else(|| ClientError::Protocol(format!("semantic export omitted {name}")))
}

fn proof(headers: &BTreeMap<String, String>, name: &str) -> Result<String, ClientError> {
    let value = headers
        .get(name)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ClientError::Protocol(format!("semantic export omitted {name}")))?;
    if value.len() > 4096 || value.bytes().any(|byte| byte.is_ascii_control()) {
        return Err(ClientError::Protocol(format!(
            "semantic export has invalid {name}"
        )));
    }
    Ok(value.clone())
}

fn proof_u64(headers: &BTreeMap<String, String>, name: &str) -> Result<u64, ClientError> {
    parse_u64(&proof(headers, name)?, name)
}

fn parse_u64(value: &str, name: &str) -> Result<u64, ClientError> {
    value
        .parse()
        .map_err(|_| ClientError::Protocol(format!("semantic export has invalid {name}")))
}

fn media_type(value: &str) -> &str {
    value.split(';').next().unwrap_or("").trim()
}
