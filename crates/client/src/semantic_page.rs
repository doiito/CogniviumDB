//! Bounded single-page reads for durable semantic derivations and projections.

use serde_json::{Map, Value};

use crate::{Client, ClientError, Endpoint, RequestOptions};

pub const MAX_SEMANTIC_PAGE_ROWS: usize = 64;
pub const MAX_SEMANTIC_PAGE_EXAMINED: usize = 65_536;
pub const MAX_SEMANTIC_PAGE_CONTINUATION_BYTES: usize = 256;
pub const MAX_SEMANTIC_PAGE_OUTPUT_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemanticDerivedPageRequest {
    pub snapshot_seq: Option<u64>,
    pub continuation: Option<String>,
    pub limit: usize,
    pub maximum_examined: usize,
    pub maximum_output_bytes: usize,
    pub deadline_ms: u64,
}

impl Default for SemanticDerivedPageRequest {
    fn default() -> Self {
        Self {
            snapshot_seq: None,
            continuation: None,
            limit: 16,
            maximum_examined: 4_096,
            maximum_output_bytes: 4 * 1024 * 1024,
            deadline_ms: 1_000,
        }
    }
}

impl SemanticDerivedPageRequest {
    pub fn validate(&self) -> Result<(), ClientError> {
        validate_request(
            self.continuation.as_deref(),
            self.limit,
            self.maximum_examined,
            self.maximum_output_bytes,
            self.deadline_ms,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionRowsPageRequest {
    pub generation: Option<u64>,
    pub continuation: Option<String>,
    pub limit: usize,
    pub maximum_examined: usize,
    pub maximum_output_bytes: usize,
    pub deadline_ms: u64,
}

impl Default for ProjectionRowsPageRequest {
    fn default() -> Self {
        Self {
            generation: None,
            continuation: None,
            limit: 16,
            maximum_examined: 4_096,
            maximum_output_bytes: 4 * 1024 * 1024,
            deadline_ms: 1_000,
        }
    }
}

impl ProjectionRowsPageRequest {
    pub fn validate(&self) -> Result<(), ClientError> {
        if self.generation == Some(0) {
            return Err(invalid_request());
        }
        validate_request(
            self.continuation.as_deref(),
            self.limit,
            self.maximum_examined,
            self.maximum_output_bytes,
            self.deadline_ms,
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SemanticDerivedPage {
    pub rows: Vec<Map<String, Value>>,
    pub snapshot_seq: u64,
    pub examined: usize,
    pub continuation: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionRowsPage {
    pub rows: Vec<Map<String, Value>>,
    pub snapshot_seq: u64,
    pub generation: u64,
    pub examined: usize,
    pub continuation: Option<String>,
}

impl Client {
    pub async fn semantic_derived_page(
        &self,
        document_id: &str,
        request: &SemanticDerivedPageRequest,
    ) -> Result<SemanticDerivedPage, ClientError> {
        validate_resource(document_id)?;
        let endpoint = Endpoint::semantic_derived_page(document_id, request)?;
        let response = self
            .execute_bounded::<Value>(
                &endpoint,
                None,
                RequestOptions::default(),
                request.maximum_output_bytes,
            )
            .await?;
        decode_derived(response.body(), document_id, request)
    }

    pub async fn projection_rows_page(
        &self,
        projection_set_id: &str,
        request: &ProjectionRowsPageRequest,
    ) -> Result<ProjectionRowsPage, ClientError> {
        validate_resource(projection_set_id)?;
        let endpoint = Endpoint::projection_rows_page(projection_set_id, request)?;
        let response = self
            .execute_bounded::<Value>(
                &endpoint,
                None,
                RequestOptions::default(),
                request.maximum_output_bytes,
            )
            .await?;
        decode_projection(response.body(), projection_set_id, request)
    }
}

fn decode_derived(
    body: &[u8],
    document_id: &str,
    request: &SemanticDerivedPageRequest,
) -> Result<SemanticDerivedPage, ClientError> {
    request.validate()?;
    validate_resource(document_id)?;
    let mut envelope = decode_envelope(body, request.maximum_output_bytes, 4)?;
    let rows = take_rows(&mut envelope)?;
    let snapshot = take_u64(&mut envelope, "snapshot_seq")?;
    let examined = take_examined(&mut envelope, request.maximum_examined)?;
    let continuation = take_continuation(&mut envelope)?;
    if !envelope.is_empty()
        || request.snapshot_seq.is_some_and(|value| value != snapshot)
        || !valid_page_shape(rows.len(), examined, continuation.as_deref(), request.limit)
    {
        return Err(protocol());
    }
    for row in &rows {
        validate_derived_row(row, document_id, snapshot)?;
    }
    Ok(SemanticDerivedPage {
        rows,
        snapshot_seq: snapshot,
        examined,
        continuation,
    })
}

fn decode_projection(
    body: &[u8],
    projection_set_id: &str,
    request: &ProjectionRowsPageRequest,
) -> Result<ProjectionRowsPage, ClientError> {
    request.validate()?;
    validate_resource(projection_set_id)?;
    let mut envelope = decode_envelope(body, request.maximum_output_bytes, 5)?;
    let rows = take_rows(&mut envelope)?;
    let snapshot = take_u64(&mut envelope, "snapshot_seq")?;
    let generation = take_u64(&mut envelope, "generation")?;
    let examined = take_examined(&mut envelope, request.maximum_examined)?;
    let continuation = take_continuation(&mut envelope)?;
    if !envelope.is_empty()
        || generation == 0
        || request.generation.is_some_and(|value| value != generation)
        || !valid_page_shape(rows.len(), examined, continuation.as_deref(), request.limit)
    {
        return Err(protocol());
    }
    for row in &rows {
        validate_projection_row(row, projection_set_id, generation, snapshot)?;
    }
    Ok(ProjectionRowsPage {
        rows,
        snapshot_seq: snapshot,
        generation,
        examined,
        continuation,
    })
}

fn decode_envelope(
    body: &[u8],
    maximum_output_bytes: usize,
    fields: usize,
) -> Result<Map<String, Value>, ClientError> {
    let value = cognivium_strict_json::parse_strict_json(
        body,
        maximum_output_bytes,
        128,
        maximum_output_bytes,
    )
    .map_err(|_| protocol())?;
    let Value::Object(envelope) = value else {
        return Err(protocol());
    };
    if envelope.len() != fields {
        return Err(protocol());
    }
    Ok(envelope)
}

fn take_rows(envelope: &mut Map<String, Value>) -> Result<Vec<Map<String, Value>>, ClientError> {
    let Value::Array(values) = envelope.remove("rows").ok_or_else(protocol)? else {
        return Err(protocol());
    };
    values
        .into_iter()
        .map(|value| match value {
            Value::Object(row) => Ok(row),
            _ => Err(protocol()),
        })
        .collect()
}

fn take_u64(envelope: &mut Map<String, Value>, field: &str) -> Result<u64, ClientError> {
    envelope
        .remove(field)
        .and_then(|value| value.as_u64())
        .ok_or_else(protocol)
}

fn take_examined(envelope: &mut Map<String, Value>, maximum: usize) -> Result<usize, ClientError> {
    take_u64(envelope, "examined")
        .and_then(|value| usize::try_from(value).map_err(|_| protocol()))
        .and_then(|value| (value <= maximum).then_some(value).ok_or_else(protocol))
}

fn take_continuation(envelope: &mut Map<String, Value>) -> Result<Option<String>, ClientError> {
    match envelope.remove("continuation").ok_or_else(protocol)? {
        Value::Null => Ok(None),
        Value::String(value) if valid_continuation(&value) => Ok(Some(value)),
        _ => Err(protocol()),
    }
}

fn valid_page_shape(
    rows: usize,
    examined: usize,
    continuation: Option<&str>,
    limit: usize,
) -> bool {
    rows <= limit && rows <= examined && continuation.is_none_or(|_| examined > 0)
}

fn validate_derived_row(
    row: &Map<String, Value>,
    document_id: &str,
    snapshot: u64,
) -> Result<(), ClientError> {
    required_string(row, "tenant_id")?;
    if required_string(row, "semantic_document_id")? != document_id
        || required_string(row, "ontology_id")?.is_empty()
        || !matches!(row.get("statement"), Some(Value::Object(_)))
    {
        return Err(protocol());
    }
    required_positive(row, "semantic_document_version")?;
    required_positive(row, "ontology_generation")?;
    validate_visibility(row, snapshot)
}

fn validate_projection_row(
    row: &Map<String, Value>,
    projection_set_id: &str,
    generation: u64,
    snapshot: u64,
) -> Result<(), ClientError> {
    required_string(row, "tenant_id")?;
    required_string(row, "semantic_document_id")?;
    if required_string(row, "projection_set_id")? != projection_set_id
        || required_positive(row, "projection_generation")? != generation
        || !matches!(row.get("row"), Some(Value::Object(_)))
    {
        return Err(protocol());
    }
    required_positive(row, "semantic_document_version")?;
    validate_visibility(row, snapshot)
}

fn validate_visibility(row: &Map<String, Value>, snapshot: u64) -> Result<(), ClientError> {
    let system_from = required_positive(row, "system_from")?;
    let system_to = match row.get("system_to") {
        Some(Value::Null) => None,
        Some(value) => Some(value.as_u64().ok_or_else(protocol)?),
        None => return Err(protocol()),
    };
    if system_from > snapshot || system_to.is_some_and(|end| snapshot >= end) {
        return Err(protocol());
    }
    Ok(())
}

fn required_string<'a>(row: &'a Map<String, Value>, field: &str) -> Result<&'a str, ClientError> {
    row.get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= 1024)
        .ok_or_else(protocol)
}

fn required_positive(row: &Map<String, Value>, field: &str) -> Result<u64, ClientError> {
    row.get(field)
        .and_then(Value::as_u64)
        .filter(|value| *value > 0)
        .ok_or_else(protocol)
}

fn validate_request(
    continuation: Option<&str>,
    limit: usize,
    maximum_examined: usize,
    maximum_output_bytes: usize,
    deadline_ms: u64,
) -> Result<(), ClientError> {
    if !(1..=MAX_SEMANTIC_PAGE_ROWS).contains(&limit)
        || !(1..=MAX_SEMANTIC_PAGE_EXAMINED).contains(&maximum_examined)
        || !(2 * 1024..=MAX_SEMANTIC_PAGE_OUTPUT_BYTES).contains(&maximum_output_bytes)
        || !(1..=30_000).contains(&deadline_ms)
        || continuation.is_some_and(|value| !valid_continuation(value))
    {
        return Err(invalid_request());
    }
    Ok(())
}

fn validate_resource(value: &str) -> Result<(), ClientError> {
    if value.is_empty() || value.len() > 1024 {
        Err(invalid_request())
    } else {
        Ok(())
    }
}

fn valid_continuation(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_SEMANTIC_PAGE_CONTINUATION_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn invalid_request() -> ClientError {
    ClientError::request(
        "semantic page request exceeds its cursor, row, work, byte or deadline bound",
    )
}

fn protocol() -> ClientError {
    ClientError::Protocol("semantic page violates its response contract".into())
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::sync::{Arc, Mutex};

    use serde::Deserialize;

    use super::*;
    use crate::{
        ClientConfig, PROTOCOL_VERSION, Transport, TransportFuture, TransportRequest,
        TransportResponse,
    };

    #[derive(Debug, Deserialize)]
    struct Contract {
        valid_derived: Derived,
        valid_projection: Projection,
        invalid_responses: Vec<Invalid>,
    }

    #[derive(Debug, Deserialize)]
    struct Derived {
        document_id: String,
        snapshot_seq: u64,
        continuation: String,
        limit: usize,
        maximum_examined: usize,
        maximum_output_bytes: usize,
        deadline_ms: u64,
        path_and_query: String,
        body: String,
    }

    #[derive(Debug, Deserialize)]
    struct Projection {
        projection_set_id: String,
        generation: u64,
        continuation: String,
        limit: usize,
        maximum_examined: usize,
        maximum_output_bytes: usize,
        deadline_ms: u64,
        path_and_query: String,
        body: String,
    }

    #[derive(Debug, Deserialize)]
    struct Invalid {
        kind: String,
        body: String,
    }

    #[derive(Clone)]
    struct Reply {
        body: Vec<u8>,
        observed: Arc<Mutex<Vec<TransportRequest>>>,
    }

    impl fmt::Debug for Reply {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("Reply")
        }
    }

    impl Transport for Reply {
        fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
            self.observed.lock().unwrap().push(request);
            let body = self.body.clone();
            Box::pin(async move {
                Ok(TransportResponse::new(
                    200,
                    [
                        ("content-type".into(), "application/json".into()),
                        (
                            "x-cognivium-protocol-version".into(),
                            PROTOCOL_VERSION.into(),
                        ),
                    ],
                    body,
                ))
            })
        }
    }

    fn contract() -> Contract {
        serde_json::from_str(include_str!("../../../sdk/contract/v1-semantic-pages.json")).unwrap()
    }

    fn derived(value: &Derived) -> SemanticDerivedPageRequest {
        SemanticDerivedPageRequest {
            snapshot_seq: Some(value.snapshot_seq),
            continuation: Some(value.continuation.clone()),
            limit: value.limit,
            maximum_examined: value.maximum_examined,
            maximum_output_bytes: value.maximum_output_bytes,
            deadline_ms: value.deadline_ms,
        }
    }

    fn projection(value: &Projection) -> ProjectionRowsPageRequest {
        ProjectionRowsPageRequest {
            generation: Some(value.generation),
            continuation: Some(value.continuation.clone()),
            limit: value.limit,
            maximum_examined: value.maximum_examined,
            maximum_output_bytes: value.maximum_output_bytes,
            deadline_ms: value.deadline_ms,
        }
    }

    fn reply_client(body: impl Into<Vec<u8>>) -> (Client, Arc<Mutex<Vec<TransportRequest>>>) {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let transport = Arc::new(Reply {
            body: body.into(),
            observed: Arc::clone(&observed),
        });
        let config = ClientConfig::builder("https://db.example", "secret-token")
            .max_response_bytes(MAX_SEMANTIC_PAGE_OUTPUT_BYTES)
            .build()
            .unwrap();
        (Client::with_transport(config, transport).unwrap(), observed)
    }

    #[tokio::test]
    async fn shared_fixture_preserves_u64_general_json_paths_and_transport_cap() {
        let contract = contract();
        let derived_request = derived(&contract.valid_derived);
        let endpoint =
            Endpoint::semantic_derived_page(&contract.valid_derived.document_id, &derived_request)
                .unwrap();
        assert_eq!(
            endpoint.path_and_query(),
            contract.valid_derived.path_and_query
        );
        let (client, observed) = reply_client(contract.valid_derived.body);
        let page = client
            .semantic_derived_page(&contract.valid_derived.document_id, &derived_request)
            .await
            .unwrap();
        assert_eq!(page.snapshot_seq, u64::MAX);
        assert_eq!(
            page.rows[0]["statement"]["future"]["large"].as_u64(),
            Some(9_007_199_254_740_993)
        );
        assert_eq!(
            observed.lock().unwrap()[0].max_response_bytes,
            derived_request.maximum_output_bytes
        );

        let projection_request = projection(&contract.valid_projection);
        assert_eq!(
            Endpoint::projection_rows_page(
                &contract.valid_projection.projection_set_id,
                &projection_request,
            )
            .unwrap()
            .path_and_query(),
            contract.valid_projection.path_and_query
        );
        let (client, _) = reply_client(contract.valid_projection.body);
        let page = client
            .projection_rows_page(
                &contract.valid_projection.projection_set_id,
                &projection_request,
            )
            .await
            .unwrap();
        assert_eq!(page.snapshot_seq, u64::MAX);
        assert_eq!(page.generation, u64::MAX);
    }

    #[tokio::test]
    async fn local_request_and_all_shared_response_oracles_fail_closed() {
        let (client, observed) = reply_client(b"{}".to_vec());
        for request in [
            SemanticDerivedPageRequest {
                limit: 0,
                ..Default::default()
            },
            SemanticDerivedPageRequest {
                maximum_examined: 65_537,
                ..Default::default()
            },
            SemanticDerivedPageRequest {
                continuation: Some("bad=".into()),
                ..Default::default()
            },
        ] {
            assert!(matches!(
                client.semantic_derived_page("document", &request).await,
                Err(ClientError::InvalidRequest(_))
            ));
        }
        assert!(matches!(
            client
                .projection_rows_page(
                    "projection",
                    &ProjectionRowsPageRequest {
                        generation: Some(0),
                        ..Default::default()
                    }
                )
                .await,
            Err(ClientError::InvalidRequest(_))
        ));
        assert!(observed.lock().unwrap().is_empty());

        let contract = contract();
        let derived_request = derived(&contract.valid_derived);
        let projection_request = projection(&contract.valid_projection);
        for invalid in contract.invalid_responses {
            let (client, _) = reply_client(invalid.body);
            let result = if invalid.kind == "derived" {
                client
                    .semantic_derived_page(&contract.valid_derived.document_id, &derived_request)
                    .await
                    .map(|_| ())
            } else {
                client
                    .projection_rows_page(
                        &contract.valid_projection.projection_set_id,
                        &projection_request,
                    )
                    .await
                    .map(|_| ())
            };
            assert!(matches!(result, Err(ClientError::Protocol(_))));
        }
    }
}
