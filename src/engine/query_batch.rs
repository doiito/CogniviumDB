//! Stable, typed Arrow batches from governed Query Language pages.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float64Builder, Int64Builder, LargeBinaryBuilder, StringBuilder, UInt64Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use cognivium_common::MemoryReservation;
use cognivium_query::{BoundProjection, ClaimQueryFieldType, EntityKind, claim_query_field_type};
use serde_json::Value;

#[cfg(feature = "sql")]
mod direct;
#[cfg(feature = "sql")]
pub(super) use direct::DirectBatch;

use super::query::page::QueryPageRegistry;
use super::*;

#[derive(Debug, Clone, Copy)]
enum ColumnType {
    Utf8,
    Float64,
    Int64,
    UInt64,
    Boolean,
    Json,
}

impl ColumnType {
    fn arrow(self) -> DataType {
        match self {
            Self::Utf8 => DataType::Utf8,
            Self::Float64 => DataType::Float64,
            Self::Int64 => DataType::Int64,
            Self::UInt64 => DataType::UInt64,
            Self::Boolean => DataType::Boolean,
            Self::Json => DataType::LargeBinary,
        }
    }
}

#[derive(Debug, Clone)]
struct Column {
    name: String,
    kind: ColumnType,
    whole_row: bool,
    typed_attribute: bool,
}

/// A schema fixed by the bound query, never inferred from an arbitrary page.
#[derive(Debug, Clone)]
pub struct QueryBatchSchema {
    schema: SchemaRef,
    columns: Vec<Column>,
}

impl QueryBatchSchema {
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn from_bound(query: &BoundQuery) -> Result<Self> {
        Self::with_attributes(query, &BTreeMap::new())
    }

    pub(super) fn with_attributes(
        query: &BoundQuery,
        attributes: &BTreeMap<String, DataType>,
    ) -> Result<Self> {
        let mut matched = 0;
        let mut columns = Vec::new();
        let mut seen = BTreeSet::new();
        for projection in &query.output {
            let (name, kind, whole_row) = match projection {
                BoundProjection::Entity { alias } => {
                    let whole = query.relationship.is_none();
                    (
                        if whole {
                            "entity".to_owned()
                        } else {
                            alias.clone()
                        },
                        ColumnType::Json,
                        whole,
                    )
                }
                BoundProjection::Field { alias, field } => {
                    let entity = if alias == &query.primary_alias {
                        query.entity
                    } else {
                        query
                            .relationship
                            .as_ref()
                            .filter(|r| &r.alias == alias)
                            .map(|r| r.entity)
                            .ok_or_else(|| {
                                Error::InvalidInput("unknown query projection alias".into())
                            })?
                    };
                    (
                        if query.relationship.is_none() {
                            field.clone()
                        } else {
                            format!("{alias}.{field}")
                        },
                        field_type(entity, field)?,
                        false,
                    )
                }
                BoundProjection::Count => ("count".to_owned(), ColumnType::UInt64, false),
            };
            if seen.insert(name.clone()) {
                let typed = attributes.get(&name);
                let kind = if let Some(ty) = typed {
                    if !matches!(projection, BoundProjection::Field { field, .. } if field.starts_with("attr."))
                    {
                        return Err(Error::InvalidInput(
                            "only projected attributes can declare an Arrow type".into(),
                        ));
                    }
                    matched += 1;
                    match ty {
                        DataType::Utf8 => ColumnType::Utf8,
                        DataType::Int64 => ColumnType::Int64,
                        DataType::UInt64 => ColumnType::UInt64,
                        DataType::Float64 => ColumnType::Float64,
                        DataType::Boolean => ColumnType::Boolean,
                        _ => {
                            return Err(Error::InvalidInput(
                                "unsupported Arrow attribute type".into(),
                            ));
                        }
                    }
                } else {
                    kind
                };
                columns.push(Column {
                    typed_attribute: typed.is_some(),
                    name,
                    kind,
                    whole_row,
                });
            }
        }
        if matched != attributes.len() {
            return Err(Error::InvalidInput(
                "Arrow attribute must be projected by name".into(),
            ));
        }
        if columns.is_empty() {
            return Err(Error::InvalidInput(
                "query has no Arrow projection columns".into(),
            ));
        }
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|column| Field::new(&column.name, column.kind.arrow(), true))
                .collect::<Vec<_>>(),
        ));
        Ok(Self { schema, columns })
    }

    pub(super) fn encode(&self, rows: &[Value]) -> Result<RecordBatch> {
        let mut builders = self
            .columns
            .iter()
            .map(|column| ColumnBuilder::new(column.kind, rows.len()))
            .collect::<Vec<_>>();
        for row in rows {
            let object = row.as_object().ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "query row is not an object".into(),
            })?;
            for (column, builder) in self.columns.iter().zip(builders.iter_mut()) {
                let value = if column.whole_row {
                    Some(row)
                } else {
                    object.get(&column.name)
                };
                if column.typed_attribute {
                    builder.append_attribute(column.kind, value)?;
                } else {
                    builder.append(value)?;
                }
            }
        }
        self.finish_builders(builders)
    }

    fn finish_builders(&self, builders: Vec<ColumnBuilder>) -> Result<RecordBatch> {
        let arrays: Vec<ArrayRef> = builders.into_iter().map(ColumnBuilder::finish).collect();
        RecordBatch::try_new(self.schema(), arrays).map_err(|error| Error::Corruption {
            offset: 0,
            reason: format!("query Arrow batch construction failed: {error}"),
        })
    }
}

fn field_type(entity: EntityKind, field: &str) -> Result<ColumnType> {
    if entity == EntityKind::Claim {
        return Ok(
            match claim_query_field_type(field)
                .ok_or_else(|| Error::InvalidInput("unknown Claim query batch field".into()))?
            {
                ClaimQueryFieldType::Utf8 => ColumnType::Utf8,
                ClaimQueryFieldType::Float64 => ColumnType::Float64,
                ClaimQueryFieldType::Int64 => ColumnType::Int64,
                ClaimQueryFieldType::UInt64 => ColumnType::UInt64,
                ClaimQueryFieldType::Json => ColumnType::Json,
            },
        );
    }
    Ok(match (entity, field) {
        (EntityKind::Evidence, "trust") => ColumnType::Float64,
        (_, "valid_from" | "valid_to") => ColumnType::Int64,
        (EntityKind::Resource, "version" | "system_from" | "system_to")
        | (EntityKind::Evidence, "artifact_version" | "artifact_system_from" | "commit_seq") => {
            ColumnType::UInt64
        }
        (EntityKind::Resource, "deleted") => ColumnType::Boolean,
        (_, value) if value.starts_with("attr.") => ColumnType::Json,
        _ => ColumnType::Utf8,
    })
}

enum ColumnBuilder {
    Utf8(StringBuilder),
    Float64(Float64Builder),
    Int64(Int64Builder),
    UInt64(UInt64Builder),
    Boolean(BooleanBuilder),
    Json(LargeBinaryBuilder),
}

impl ColumnBuilder {
    fn new(kind: ColumnType, rows: usize) -> Self {
        match kind {
            ColumnType::Utf8 => Self::Utf8(StringBuilder::with_capacity(rows, 0)),
            ColumnType::Float64 => Self::Float64(Float64Builder::with_capacity(rows)),
            ColumnType::Int64 => Self::Int64(Int64Builder::with_capacity(rows)),
            ColumnType::UInt64 => Self::UInt64(UInt64Builder::with_capacity(rows)),
            ColumnType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(rows)),
            ColumnType::Json => Self::Json(LargeBinaryBuilder::with_capacity(rows, 0)),
        }
    }

    fn append_attribute(&mut self, kind: ColumnType, value: Option<&Value>) -> Result<()> {
        // Never silently round large integer identifiers into floating point.
        if matches!(kind, ColumnType::Float64)
            && let Some(Value::Number(n)) = value
            && !n.is_f64()
            && n.as_i64().is_none_or(|n| n.unsigned_abs() > (1_u64 << 53))
        {
            return Err(Error::InvalidInput(
                "integer attribute exceeds the exact Float64 range".into(),
            ));
        }
        self.append(value).map_err(|_| {
            Error::InvalidInput("attribute value does not match the declared Arrow type".into())
        })?;
        Ok(())
    }
    fn append(&mut self, value: Option<&Value>) -> Result<()> {
        let Some(value) = value.filter(|v| !v.is_null()) else {
            match self {
                Self::Utf8(v) => v.append_null(),
                Self::Float64(v) => v.append_null(),
                Self::Int64(v) => v.append_null(),
                Self::UInt64(v) => v.append_null(),
                Self::Boolean(v) => v.append_null(),
                Self::Json(v) => v.append_null(),
            }
            return Ok(());
        };
        let invalid = || Error::Corruption {
            offset: 0,
            reason: "query row does not match its Arrow schema".into(),
        };
        match self {
            Self::Utf8(v) => v.append_value(value.as_str().ok_or_else(invalid)?),
            Self::Float64(v) => v.append_value(value.as_f64().ok_or_else(invalid)?),
            Self::Int64(v) => v.append_value(value.as_i64().ok_or_else(invalid)?),
            Self::UInt64(v) => v.append_value(value.as_u64().ok_or_else(invalid)?),
            Self::Boolean(v) => v.append_value(value.as_bool().ok_or_else(invalid)?),
            Self::Json(v) => v.append_value(serde_json::to_vec(value)?),
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Utf8(mut v) => Arc::new(v.finish()),
            Self::Float64(mut v) => Arc::new(v.finish()),
            Self::Int64(mut v) => Arc::new(v.finish()),
            Self::UInt64(mut v) => Arc::new(v.finish()),
            Self::Boolean(mut v) => Arc::new(v.finish()),
            Self::Json(mut v) => Arc::new(v.finish()),
        }
    }
}

/// Holds the authorized page and its Arrow allocation until the caller hands
/// the batch to its consumer. Callers must recheck `value` at publication.
#[must_use]
pub struct AuthorizedQueryBatch {
    page: AuthorizedQueryPageResponse,
    batch: RecordBatch,
    _memory: MemoryReservation,
}

impl std::fmt::Debug for AuthorizedQueryBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedQueryBatch")
            .field("rows", &self.batch.num_rows())
            .finish_non_exhaustive()
    }
}

impl AuthorizedQueryBatch {
    pub fn value(&self, db: &Database) -> Result<&RecordBatch> {
        self.page.value(db)?;
        Ok(&self.batch)
    }

    pub fn continuation(&self) -> Option<&str> {
        self.page.response.continuation.as_deref()
    }

    pub fn rollback(&self, db: &Database) {
        self.page.rollback(db);
    }
}

/// Cancels the complete governed page session when the batch consumer closes.
/// The two token slots cover a queued successor being rolled back while its
/// predecessor remains live in the registry.
#[must_use]
struct QueryBatchSession {
    pages: QueryPageRegistry,
    latest: Option<String>,
    predecessor: Option<String>,
}

impl std::fmt::Debug for QueryBatchSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryBatchSession").finish_non_exhaustive()
    }
}

impl QueryBatchSession {
    fn observe(&mut self, batch: &AuthorizedQueryBatch) {
        if let Some(token) = batch.continuation() {
            self.predecessor = self.latest.replace(token.to_owned());
        }
    }

    fn cancel(&mut self) {
        if let Some(token) = self.latest.take() {
            self.pages.rollback_successor(None, &token);
        }
        if let Some(token) = self.predecessor.take() {
            self.pages.rollback_successor(None, &token);
        }
    }
}

impl Drop for QueryBatchSession {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// A bounded batch cursor. Each `next` needs a fresh, authenticated context.
#[must_use]
pub struct GovernedQueryBatchCursor {
    schema: QueryBatchSchema,
    request: QueryPageRequest,
    session: QueryBatchSession,
    done: bool,
}

impl std::fmt::Debug for GovernedQueryBatchCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedQueryBatchCursor")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl GovernedQueryBatchCursor {
    pub fn schema(&self) -> SchemaRef {
        self.schema.schema()
    }

    pub fn next(
        &mut self,
        db: &Database,
        context: SecurityQueryContext,
    ) -> Result<Option<AuthorizedQueryBatch>> {
        if self.done {
            return Ok(None);
        }
        let batch =
            match db.query_page_batch_with_security_context(context, &self.request, &self.schema) {
                Ok(batch) => batch,
                Err(error) => {
                    self.done = true;
                    self.session.cancel();
                    return Err(error);
                }
            };
        self.session.observe(&batch);
        match batch.continuation() {
            Some(token) => {
                self.request = QueryPageRequest {
                    query: None,
                    continuation: Some(token.to_owned()),
                    page_rows: None,
                    execution: None,
                };
            }
            None => {
                self.done = true;
                self.session.cancel();
            }
        }
        Ok(Some(batch))
    }
}

impl Database {
    pub fn governed_query_batch_cursor(
        &self,
        query: QueryRequest,
        page_rows: usize,
        execution: QueryPageExecution,
    ) -> Result<GovernedQueryBatchCursor> {
        self.governed_query_batch_cursor_with_attributes(
            query,
            page_rows,
            execution,
            &BTreeMap::new(),
        )
    }

    /// Fix the Arrow types of projected dynamic attributes for every page.
    /// Name keys as returned by the query (e.g. `attr.price` or `r.attr.price`
    /// for a relationship). Missing or null values yield NULL. Only Utf8,
    /// Boolean, Int64, UInt64 and Float64 are supported. Integer inputs to
    /// Float64 must be in the inclusive range -2^53 through 2^53.
    /// Undeclared attributes keep the existing LargeBinary JSON encoding.
    pub fn governed_query_batch_cursor_with_attributes(
        &self,
        query: QueryRequest,
        page_rows: usize,
        execution: QueryPageExecution,
        attributes: &BTreeMap<String, DataType>,
    ) -> Result<GovernedQueryBatchCursor> {
        let schema = QueryBatchSchema::with_attributes(&self.bind_batch(&query)?, attributes)?;
        Ok(GovernedQueryBatchCursor {
            schema,
            request: QueryPageRequest {
                query: Some(query),
                continuation: None,
                page_rows: Some(page_rows),
                execution: Some(execution),
            },
            session: QueryBatchSession {
                pages: self.query_pages.clone(),
                latest: None,
                predecessor: None,
            },
            done: false,
        })
    }
    pub fn prepare_query_batch_schema(&self, request: &QueryRequest) -> Result<QueryBatchSchema> {
        QueryBatchSchema::from_bound(&self.bind_batch(request)?)
    }

    fn bind_batch(&self, request: &QueryRequest) -> Result<BoundQuery> {
        let snapshot = self.metrics()?.commit_seq;
        let (query, _) = cognivium_query::compile(
            &request.cypher,
            &request.parameters,
            snapshot,
            request.valid_time.unwrap_or_else(now_millis),
            request.max_rows,
        )
        .map_err(|error| Error::InvalidInput(error.to_string()))?;
        Ok(query)
    }

    fn query_page_batch_with_security_context(
        &self,
        context: SecurityQueryContext,
        request: &QueryPageRequest,
        schema: &QueryBatchSchema,
    ) -> Result<AuthorizedQueryBatch> {
        let page = self.query_page_with_security_context(context, request)?;
        let encoded = (|| -> Result<(RecordBatch, MemoryReservation)> {
            page.value(self)?;
            let wire_len = crate::wire_json::encoded_len(&page.response.rows)?;
            let positions = page
                .response
                .rows
                .len()
                .checked_mul(schema.columns.len())
                .ok_or_else(|| Error::InvalidInput("Arrow batch size overflow".into()))?;
            let upper = wire_len
                .checked_mul(8)
                .and_then(|n| n.checked_add(positions.checked_mul(64)?))
                .and_then(|n| n.checked_add(schema.columns.len().checked_mul(256)?))
                .and_then(|n| n.checked_add(8192))
                .ok_or_else(|| Error::InvalidInput("Arrow batch size overflow".into()))?;
            let budget =
                self.query_result_memory
                    .bounded_child(upper)
                    .map_err(|_| Error::Backpressure {
                        code: "QUERY_ARROW_BATCH_MEMORY".into(),
                        message: "query Arrow batch budget unavailable".into(),
                    })?;
            let mut memory = budget.reserve(upper).map_err(|_| Error::Backpressure {
                code: "QUERY_ARROW_BATCH_MEMORY".into(),
                message: "query Arrow batch budget unavailable".into(),
            })?;
            let batch = schema.encode(&page.response.rows)?;
            let retained = batch
                .get_array_memory_size()
                .checked_add(4096)
                .ok_or_else(|| Error::InvalidInput("Arrow batch size overflow".into()))?;
            if retained > upper {
                return Err(Error::Backpressure {
                    code: "QUERY_ARROW_BATCH_MEMORY".into(),
                    message: "query Arrow batch exceeded its reservation".into(),
                });
            }
            memory
                .shrink(upper - retained)
                .map_err(|_| Error::Forbidden)?;
            page.value(self)?;
            Ok((batch, memory))
        })();
        match encoded {
            Ok((batch, memory)) => Ok(AuthorizedQueryBatch {
                page,
                batch,
                _memory: memory,
            }),
            Err(error) => {
                page.rollback(self);
                Err(error)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        Array, BooleanArray, Float64Array, Int64Array, LargeBinaryArray, StringArray, UInt64Array,
    };

    #[test]
    fn bound_projection_schema_is_stable_and_typed_across_empty_pages() {
        let (bound, _) = cognivium_query::compile(
            "MATCH (r:Resource) RETURN r.id, r.version, r.deleted, r.attr.custom LIMIT 3",
            &BTreeMap::new(),
            3,
            1,
            3,
        )
        .unwrap();
        let schema = QueryBatchSchema::from_bound(&bound).unwrap();
        assert_eq!(schema.schema().fields().len(), 4);
        assert_eq!(schema.schema().field(0).data_type(), &DataType::Utf8);
        assert_eq!(schema.schema().field(1).data_type(), &DataType::UInt64);
        assert_eq!(schema.schema().field(2).data_type(), &DataType::Boolean);
        assert_eq!(schema.schema().field(3).data_type(), &DataType::LargeBinary);
        let rows = vec![
            serde_json::json!({
                "id":"r-a", "version":7, "deleted":false,
                "attr.custom":{"nested":[1,2]}
            }),
            serde_json::json!({"id":"r-b", "version":8, "deleted":true}),
        ];
        let batch = schema.encode(&rows).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "r-a"
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(1),
            8
        );
        assert!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(1)
        );
        let json = batch
            .column(3)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(json.value(0)).unwrap(),
            rows[0]["attr.custom"]
        );
        assert!(json.is_null(1));
        let empty = schema.encode(&[]).unwrap();
        assert_eq!(empty.schema(), batch.schema());
        assert_eq!(empty.num_rows(), 0);
    }

    #[test]
    fn claim_confidence_and_count_have_numeric_arrow_types() {
        let (bound, _) = cognivium_query::compile(
            "MATCH (c:Claim) RETURN c.id, c.confidence LIMIT 2",
            &BTreeMap::new(),
            1,
            1,
            2,
        )
        .unwrap();
        let schema = QueryBatchSchema::from_bound(&bound).unwrap();
        let batch = schema
            .encode(&[serde_json::json!({"id":"c-a","confidence":0.75})])
            .unwrap();
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            0.75
        );
        let (count, _) = cognivium_query::compile(
            "MATCH (r:Resource) RETURN COUNT(*) LIMIT 1",
            &BTreeMap::new(),
            1,
            1,
            1,
        )
        .unwrap();
        let count = QueryBatchSchema::from_bound(&count).unwrap();
        assert_eq!(count.schema().field(0).data_type(), &DataType::UInt64);
        assert_eq!(
            count
                .encode(&[serde_json::json!({"count":3})])
                .unwrap()
                .num_rows(),
            1
        );
    }

    #[test]
    fn complete_claim_fields_keep_fixed_arrow_types_and_nulls() {
        let (bound, _) = cognivium_query::compile(
            "MATCH (c:Claim) RETURN c.tenant_id, c.valid_to, c.system_to, c.evidence_ids, c.embedding, c.attributes, c.attr.risk, c.observation_id, c.superseded_by LIMIT 1",
            &BTreeMap::new(),
            3,
            1,
            1,
        )
        .unwrap();
        let schema = QueryBatchSchema::from_bound(&bound).unwrap();
        let types = schema
            .schema()
            .fields()
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            types,
            vec![
                DataType::Utf8,
                DataType::Int64,
                DataType::UInt64,
                DataType::LargeBinary,
                DataType::LargeBinary,
                DataType::LargeBinary,
                DataType::LargeBinary,
                DataType::Utf8,
                DataType::Utf8,
            ]
        );
        let row = serde_json::json!({
            "tenant_id":"tenant-a",
            "valid_to":null,
            "system_to":null,
            "evidence_ids":["evidence:1"],
            "embedding":[0.25,0.75],
            "attributes":{"risk":{"level":2}},
            "attr.risk":{"level":2},
            "observation_id":"observation:1",
            "superseded_by":null
        });
        let batch = schema.encode(std::slice::from_ref(&row)).unwrap();
        assert!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .is_null(0)
        );
        assert!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .is_null(0)
        );
        for (column, key) in [
            (3, "evidence_ids"),
            (4, "embedding"),
            (5, "attributes"),
            (6, "attr.risk"),
        ] {
            let values = batch
                .column(column)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(values.value(0)).unwrap(),
                row[key]
            );
        }
        assert!(
            batch
                .column(8)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .is_null(0)
        );
    }

    #[test]
    fn trusted_row_type_mismatch_fails_closed() {
        let (bound, _) = cognivium_query::compile(
            "MATCH (r:Resource) RETURN r.version LIMIT 1",
            &BTreeMap::new(),
            1,
            1,
            1,
        )
        .unwrap();
        let schema = QueryBatchSchema::from_bound(&bound).unwrap();
        assert!(matches!(
            schema.encode(&[serde_json::json!({"version":"7"})]),
            Err(Error::Corruption { .. })
        ));
    }
}

#[cfg(test)]
mod attribute_tests;
