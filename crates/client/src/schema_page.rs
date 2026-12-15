//! Bounded single-page reads for the four tenant schema catalogs.

use serde_json::{Map, Value};

use crate::{Client, ClientError, Endpoint, RequestOptions};

pub const MAX_SCHEMA_PAGE_ROWS: usize = 64;
pub const MAX_SCHEMA_PAGE_CONTINUATION_BYTES: usize = 4 * 1024;
pub const MAX_SCHEMA_PAGE_OUTPUT_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaCatalogKind {
    Context,
    ShapeSet,
    Ontology,
    ProjectionSet,
}

impl SchemaCatalogKind {
    pub(crate) const fn path(self) -> &'static str {
        match self {
            Self::Context => "/v1/schema/contexts/pages",
            Self::ShapeSet => "/v1/schema/shapes/pages",
            Self::Ontology => "/v1/schema/ontologies/pages",
            Self::ProjectionSet => "/v1/schema/projections/pages",
        }
    }

    const fn identity_field(self) -> &'static str {
        match self {
            Self::Context => "content_hash",
            Self::ShapeSet => "shape_set_id",
            Self::Ontology => "ontology_id",
            Self::ProjectionSet => "projection_set_id",
        }
    }

    const fn has_generation(self) -> bool {
        !matches!(self, Self::Context)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaPageRequest {
    pub continuation: Option<String>,
    pub limit: usize,
    pub maximum_output_bytes: usize,
    pub deadline_ms: u64,
}

impl Default for SchemaPageRequest {
    fn default() -> Self {
        Self {
            continuation: None,
            limit: 16,
            maximum_output_bytes: 4 * 1024 * 1024,
            deadline_ms: 1_000,
        }
    }
}

impl SchemaPageRequest {
    pub fn validate(&self) -> Result<(), ClientError> {
        if !(1..=MAX_SCHEMA_PAGE_ROWS).contains(&self.limit)
            || !(2 * 1024..=MAX_SCHEMA_PAGE_OUTPUT_BYTES).contains(&self.maximum_output_bytes)
            || !(1..=30_000).contains(&self.deadline_ms)
            || self
                .continuation
                .as_deref()
                .is_some_and(|token| !valid_continuation(token))
        {
            return Err(ClientError::request(
                "schema page request exceeds its cursor, row, byte or deadline bound",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SchemaCatalogPage {
    pub rows: Vec<Map<String, Value>>,
    pub revision: u64,
    pub examined: usize,
    pub continuation: Option<String>,
}

impl Client {
    pub async fn schema_page(
        &self,
        kind: SchemaCatalogKind,
        request: &SchemaPageRequest,
    ) -> Result<SchemaCatalogPage, ClientError> {
        request.validate()?;
        let endpoint = Endpoint::schema_page(kind, request)?;
        let response = self
            .execute_bounded::<Value>(
                &endpoint,
                None,
                RequestOptions::default(),
                request.maximum_output_bytes,
            )
            .await?;
        decode_page(response.body(), kind, request)
    }

    pub async fn context_page(
        &self,
        request: &SchemaPageRequest,
    ) -> Result<SchemaCatalogPage, ClientError> {
        self.schema_page(SchemaCatalogKind::Context, request).await
    }

    pub async fn shape_set_page(
        &self,
        request: &SchemaPageRequest,
    ) -> Result<SchemaCatalogPage, ClientError> {
        self.schema_page(SchemaCatalogKind::ShapeSet, request).await
    }

    pub async fn ontology_page(
        &self,
        request: &SchemaPageRequest,
    ) -> Result<SchemaCatalogPage, ClientError> {
        self.schema_page(SchemaCatalogKind::Ontology, request).await
    }

    pub async fn projection_set_page(
        &self,
        request: &SchemaPageRequest,
    ) -> Result<SchemaCatalogPage, ClientError> {
        self.schema_page(SchemaCatalogKind::ProjectionSet, request)
            .await
    }
}

fn decode_page(
    body: &[u8],
    kind: SchemaCatalogKind,
    request: &SchemaPageRequest,
) -> Result<SchemaCatalogPage, ClientError> {
    let invalid = || ClientError::Protocol("schema page violates its response contract".into());
    let value = cognivium_strict_json::parse_strict_json(
        body,
        request.maximum_output_bytes,
        128,
        request.maximum_output_bytes,
    )
    .map_err(|_| invalid())?;
    let Value::Object(mut envelope) = value else {
        return Err(invalid());
    };
    if envelope.len() != 4
        || !envelope.contains_key("rows")
        || !envelope.contains_key("revision")
        || !envelope.contains_key("examined")
        || !envelope.contains_key("continuation")
    {
        return Err(invalid());
    }
    let Value::Array(raw_rows) = envelope.remove("rows").ok_or_else(invalid)? else {
        return Err(invalid());
    };
    let revision = envelope
        .remove("revision")
        .and_then(|value| value.as_u64())
        .ok_or_else(invalid)?;
    let examined = envelope
        .remove("examined")
        .and_then(|value| value.as_u64())
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(invalid)?;
    let continuation = match envelope.remove("continuation").ok_or_else(invalid)? {
        Value::Null => None,
        Value::String(value) if valid_continuation(&value) => Some(value),
        _ => return Err(invalid()),
    };
    let rows = raw_rows
        .into_iter()
        .map(|row| match row {
            Value::Object(row) => Ok(row),
            _ => Err(invalid()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    validate_page(
        &rows,
        revision,
        examined,
        continuation.as_deref(),
        kind,
        request,
    )?;
    Ok(SchemaCatalogPage {
        rows,
        revision,
        examined,
        continuation,
    })
}

fn validate_page(
    rows: &[Map<String, Value>],
    revision: u64,
    examined: usize,
    continuation: Option<&str>,
    kind: SchemaCatalogKind,
    request: &SchemaPageRequest,
) -> Result<(), ClientError> {
    let invalid = || ClientError::Protocol("schema page violates its response contract".into());
    if rows.len() > request.limit
        || examined < rows.len()
        || examined > request.limit
        || examined > rows.len().saturating_add(1)
        || (rows.is_empty() && (examined != 0 || continuation.is_some()))
        || (continuation.is_some() && revision == 0)
    {
        return Err(invalid());
    }
    let mut previous: Option<(&str, u64)> = None;
    for row in rows {
        let id = row
            .get(kind.identity_field())
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty() && value.len() <= 1024)
            .ok_or_else(invalid)?;
        let generation = if kind.has_generation() {
            row.get("generation")
                .and_then(Value::as_u64)
                .filter(|value| *value != 0)
                .ok_or_else(invalid)?
        } else {
            0
        };
        if previous.is_some_and(|previous| previous >= (id, generation)) {
            return Err(invalid());
        }
        previous = Some((id, generation));
    }
    Ok(())
}

fn valid_continuation(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_SCHEMA_PAGE_CONTINUATION_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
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
        valid_context: Valid,
        invalid_responses: Vec<Invalid>,
    }

    #[derive(Debug, Deserialize)]
    struct Valid {
        continuation: String,
        limit: usize,
        maximum_output_bytes: usize,
        deadline_ms: u64,
        path_and_query: String,
        body: String,
    }

    #[derive(Debug, Deserialize)]
    struct Invalid {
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
        serde_json::from_str(include_str!("../../../sdk/contract/v1-schema-pages.json")).unwrap()
    }

    fn request(valid: &Valid) -> SchemaPageRequest {
        SchemaPageRequest {
            continuation: Some(valid.continuation.clone()),
            limit: valid.limit,
            maximum_output_bytes: valid.maximum_output_bytes,
            deadline_ms: valid.deadline_ms,
        }
    }

    fn reply_client(body: impl Into<Vec<u8>>) -> (Client, Arc<Mutex<Vec<TransportRequest>>>) {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let transport = Arc::new(Reply {
            body: body.into(),
            observed: observed.clone(),
        });
        let config = ClientConfig::builder("https://db.example", "secret-token")
            .max_response_bytes(MAX_SCHEMA_PAGE_OUTPUT_BYTES)
            .build()
            .unwrap();
        (Client::with_transport(config, transport).unwrap(), observed)
    }

    #[tokio::test]
    async fn shared_fixture_preserves_u64_float_unknown_fields_and_transport_cap() {
        let contract = contract();
        let request = request(&contract.valid_context);
        let endpoint = Endpoint::schema_page(SchemaCatalogKind::Context, &request).unwrap();
        assert_eq!(
            endpoint.path_and_query(),
            contract.valid_context.path_and_query
        );
        let (client, observed) = reply_client(contract.valid_context.body);
        let page = client.context_page(&request).await.unwrap();
        assert_eq!(page.revision, u64::MAX);
        assert_eq!(
            page.rows[0]["future"]["large"].as_u64(),
            Some(9_007_199_254_740_993)
        );
        assert_eq!(page.rows[0]["future"]["ratio"].as_f64(), Some(1.25));
        assert_eq!(
            observed.lock().unwrap()[0].max_response_bytes,
            request.maximum_output_bytes
        );
    }

    #[tokio::test]
    async fn invalid_requests_do_not_call_transport_and_invalid_pages_fail_protocol() {
        let (client, observed) = reply_client(b"{}".to_vec());
        for request in [
            SchemaPageRequest {
                limit: 0,
                ..Default::default()
            },
            SchemaPageRequest {
                limit: 65,
                ..Default::default()
            },
            SchemaPageRequest {
                maximum_output_bytes: 2047,
                ..Default::default()
            },
            SchemaPageRequest {
                deadline_ms: 0,
                ..Default::default()
            },
            SchemaPageRequest {
                continuation: Some("bad=".into()),
                ..Default::default()
            },
        ] {
            assert!(matches!(
                client.context_page(&request).await,
                Err(ClientError::InvalidRequest(_))
            ));
        }
        assert!(observed.lock().unwrap().is_empty());

        let contract = contract();
        for invalid in contract.invalid_responses {
            let (client, _) = reply_client(invalid.body);
            assert!(matches!(
                client.context_page(&SchemaPageRequest::default()).await,
                Err(ClientError::Protocol(_))
            ));
        }
    }

    #[test]
    fn four_kinds_require_their_native_strict_key_order() {
        for (kind, body) in [
            (
                SchemaCatalogKind::Context,
                r#"{"rows":[{"content_hash":"a"}],"revision":1,"examined":1,"continuation":null}"#,
            ),
            (
                SchemaCatalogKind::ShapeSet,
                r#"{"rows":[{"shape_set_id":"a","generation":1}],"revision":1,"examined":1,"continuation":null}"#,
            ),
            (
                SchemaCatalogKind::Ontology,
                r#"{"rows":[{"ontology_id":"a","generation":1}],"revision":1,"examined":1,"continuation":null}"#,
            ),
            (
                SchemaCatalogKind::ProjectionSet,
                r#"{"rows":[{"projection_set_id":"a","generation":1}],"revision":1,"examined":1,"continuation":null}"#,
            ),
        ] {
            decode_page(body.as_bytes(), kind, &SchemaPageRequest::default()).unwrap();
        }
    }
}
