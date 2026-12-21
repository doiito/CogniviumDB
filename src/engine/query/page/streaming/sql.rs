//! SQL bindings for ordinary databases. Only the trusted host selects scope.
use super::*;
use arrow_array::RecordBatch;
use arrow_schema::{DataType, SchemaRef};
use cognivium_sql_datafusion as sql;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};

mod graph;
pub use graph::SqlGraphScope;
mod guard;
mod pushdown;
mod retrieval;
pub use retrieval::SqlRetrievalInfo;
mod visibility;
mod wire;
pub(crate) use wire::SqlWire;

#[cfg(test)]
mod tests;

const CLAIMS: &[&str] = &[
    "id",
    "subject",
    "predicate",
    "status",
    "confidence",
    "valid_from",
    "valid_to",
    "system_from",
    "system_to",
    "observation_id",
    "superseded_by",
    "text",
];
const RESOURCES: &[&str] = &[
    "id",
    "kind",
    "version",
    "system_from",
    "system_to",
    "deleted",
];

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum SqlAttribute {
    Utf8,
    Int64,
    #[serde(rename = "uint64", alias = "u_int64")]
    UInt64,
    Float64,
    Boolean,
}

impl SqlAttribute {
    fn arrow(self) -> DataType {
        match self {
            Self::Utf8 => DataType::Utf8,
            Self::Int64 => DataType::Int64,
            Self::UInt64 => DataType::UInt64,
            Self::Float64 => DataType::Float64,
            Self::Boolean => DataType::Boolean,
        }
    }
}

/// Read-only, single-tenant SQL. Dynamic fields are addressed as "attr.name".
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SqlRequest {
    pub sql: String,
    pub snapshot_seq: Option<u64>,
    pub valid_time: Option<i64>,
    pub max_scan_rows: usize,
    pub max_rows: usize,
    pub deadline_ms: u64,
    pub retrieval: Option<RetrievalRequest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graph: Option<SqlGraphScope>,
    pub claim_attributes: BTreeMap<String, SqlAttribute>,
    pub resource_attributes: BTreeMap<String, SqlAttribute>,
}

impl Default for SqlRequest {
    fn default() -> Self {
        Self {
            sql: String::new(),
            snapshot_seq: None,
            valid_time: None,
            max_scan_rows: 1_000_000,
            max_rows: 1_000,
            deadline_ms: 1_000,
            retrieval: None,
            graph: None,
            claim_attributes: BTreeMap::new(),
            resource_attributes: BTreeMap::new(),
        }
    }
}

/// Logical reads, visible only to trusted embedded callers. Counts cover
/// every scan of the statement and do not measure physical disk reads.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SqlScanMetrics {
    pub point_scans: usize,
    pub index_scans: usize,
    pub index_paths: usize,
    pub ordered_scans: usize,
    pub authority_batches: usize,
    pub count_only_rows: usize,
    pub temporal_hits: usize,
    pub graph_documents: usize,
    pub graph_edges: usize,
    pub native_counts: usize,
    pub bounded_scans: usize,
    pub direct_rows: usize,
    pub temporal_updates: usize,
}

#[derive(Default)]
struct Counters {
    point_scans: AtomicUsize,
    index_scans: AtomicUsize,
    index_paths: AtomicUsize,
    ordered_scans: AtomicUsize,
    authority_batches: AtomicUsize,
    count_only_rows: AtomicUsize,
    temporal_hits: AtomicUsize,
    graph_documents: AtomicUsize,
    graph_edges: AtomicUsize,
    native_counts: AtomicUsize,
    bounded_scans: AtomicUsize,
    direct_rows: AtomicUsize,
    temporal_updates: AtomicUsize,
}

impl Counters {
    fn snapshot(&self) -> SqlScanMetrics {
        SqlScanMetrics {
            point_scans: self.point_scans.load(Ordering::Relaxed),
            index_scans: self.index_scans.load(Ordering::Relaxed),
            index_paths: self.index_paths.load(Ordering::Relaxed),
            ordered_scans: self.ordered_scans.load(Ordering::Relaxed),
            authority_batches: self.authority_batches.load(Ordering::Relaxed),
            count_only_rows: self.count_only_rows.load(Ordering::Relaxed),
            temporal_hits: self.temporal_hits.load(Ordering::Relaxed),
            graph_documents: self.graph_documents.load(Ordering::Relaxed),
            graph_edges: self.graph_edges.load(Ordering::Relaxed),
            native_counts: self.native_counts.load(Ordering::Relaxed),
            bounded_scans: self.bounded_scans.load(Ordering::Relaxed),
            direct_rows: self.direct_rows.load(Ordering::Relaxed),
            temporal_updates: self.temporal_updates.load(Ordering::Relaxed),
        }
    }
}

/// Keep the reservation alive for all Arrow arrays borrowed from this result.
#[derive(Debug)]
pub struct SqlResponse {
    pub snapshot_seq: u64,
    pub valid_time: i64,
    pub scanned_rows: usize,
    pub scan_metrics: SqlScanMetrics,
    pub retrieval: Option<SqlRetrievalInfo>,
    output: sql::Output,
    _lease: QueryResultLease,
}

impl SqlResponse {
    pub fn schema(&self) -> &SchemaRef {
        &self.output.schema
    }
    pub fn batches(&self) -> &[RecordBatch] {
        &self.output.batches
    }
}

struct Read {
    guard: Option<Arc<guard::Guard>>,
    db: Arc<Database>,
    tenant: TenantId,
    authority: Arc<dyn AuthorityReadSnapshot>,
    identities: Arc<dyn OrderedIdentityReadSnapshot>,
    snapshot: u64,
    valid_time: i64,
    started: Instant,
    timeout: Duration,
    maximum: usize,
    scanned: AtomicUsize,
    counters: Counters,
    _lease: QueryResultLease,
}

struct Relation {
    read: Arc<Read>,
    entity: EntityKind,
    fields: Vec<String>,
    attributes: BTreeMap<String, DataType>,
}

impl fmt::Debug for Relation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlTable")
            .field("entity", &self.entity)
            .finish_non_exhaustive()
    }
}

fn external(error: Error) -> sql::DataFusionError {
    sql::DataFusionError::External(Box::new(error))
}

fn sql_error(error: sql::DataFusionError) -> Error {
    use sql::DataFusionError as D;
    match error {
        D::Context(_, inner) => sql_error(*inner),
        D::Shared(inner) => match Arc::try_unwrap(inner) {
            Ok(inner) => sql_error(inner),
            Err(shared) => match shared.as_ref() {
                D::ResourcesExhausted(reason) => sql_error(D::ResourcesExhausted(reason.clone())),
                D::External(err) => match err.downcast_ref::<Error>() {
                    Some(Error::DeadlineExceeded) => Error::DeadlineExceeded,
                    Some(Error::Backpressure { code, message }) => Error::Backpressure {
                        code: code.clone(),
                        message: message.clone(),
                    },
                    Some(Error::InvalidInput(message)) => Error::InvalidInput(message.clone()),
                    Some(Error::Forbidden) => Error::Forbidden,
                    Some(Error::Unauthorized) => Error::Unauthorized,
                    _ => Error::Conflict("SQL retrieval failed".into()),
                },
                _ => Error::Conflict("shared SQL worker failed".into()),
            },
        },
        D::External(error) => error
            .downcast::<Error>()
            .map(|e| *e)
            .unwrap_or_else(|_| Error::Conflict("SQL worker failed".into())),
        D::ResourcesExhausted(reason) if reason == "SQL deadline" => Error::DeadlineExceeded,
        D::ResourcesExhausted(_) => Error::Backpressure {
            code: "SQL_BUDGET".into(),
            message: "SQL resource budget exceeded".into(),
        },
        _ => Error::InvalidInput("invalid or unsupported read-only SQL statement".into()),
    }
}

pub(super) struct ScanScope {
    read: Arc<Read>,
}

impl ScanScope {
    pub(super) fn charge(&self, count: usize) -> Result<()> {
        self.read
            .scanned
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(count).filter(|&n| n <= self.read.maximum)
            })
            .map(|_| ())
            .map_err(|_| query_budget_exceeded())
    }
}

impl Relation {
    fn bind(&self, columns: &[usize]) -> Result<(BoundQuery, QueryBatchSchema)> {
        // A zero-column COUNT still walks each visible row. Use the bounded
        // identity internally and strip it at the Arrow boundary.
        let columns = if columns.is_empty() {
            &[0][..]
        } else {
            columns
        };
        let projections: Vec<_> = columns.iter().map(|&i| self.fields[i].clone()).collect();
        let attributes = projections
            .iter()
            .filter_map(|k| self.attributes.get(k).map(|ty| (k.clone(), ty.clone())))
            .collect();
        let query = BoundQuery {
            entity: self.entity,
            primary_alias: "row".into(),
            explain: ExplainMode::Execute,
            relationship: None,
            snapshot: self.read.snapshot,
            valid_time: self.read.valid_time,
            predicates: vec![],
            order_by: vec![],
            skip: 0,
            output: projections
                .iter()
                .map(|field| BoundProjection::Field {
                    alias: "row".into(),
                    field: field.clone(),
                })
                .collect(),
            projections,
            aggregate_count: false,
            return_entity: false,
            // An extra candidate must trip the admission check, never a
            // successful end of stream at the host's scan budget.
            limit: self.read.maximum + 1,
        };
        let schema = QueryBatchSchema::with_attributes(&query, &attributes)?;
        Ok((query, schema))
    }

    fn table(
        read: Arc<Read>,
        entity: EntityKind,
        attrs: &BTreeMap<String, SqlAttribute>,
    ) -> Result<sql::Table> {
        let (name, fixed) = match entity {
            EntityKind::Claim => ("claims", CLAIMS),
            EntityKind::Resource => ("resources", RESOURCES),
            EntityKind::Evidence => return Err(Error::Forbidden),
        };
        if attrs.len() > 32
            || attrs
                .keys()
                .any(|k| k.is_empty() || k.len() > 256 || k.chars().any(char::is_control))
        {
            return Err(Error::InvalidInput(
                "invalid SQL attribute declaration".into(),
            ));
        }
        let attributes: BTreeMap<_, _> = attrs
            .iter()
            .map(|(k, t)| (format!("attr.{k}"), t.arrow()))
            .collect();
        let fields = fixed
            .iter()
            .map(|s| s.to_string())
            .chain(attributes.keys().cloned())
            .collect();
        let relation = Self {
            read,
            entity,
            fields,
            attributes,
        };
        let all: Vec<_> = (0..relation.fields.len()).collect();
        let schema = relation.bind(&all)?.1.schema();
        let table = sql::Table::snapshot(name, schema, Arc::new(relation));
        Ok(if entity == EntityKind::Claim {
            table.with_join_key("id")
        } else {
            table
        })
    }

    fn reader(
        &self,
        columns: &[usize],
        filters: &[sql::Predicate],
        fetch: Option<usize>,
    ) -> Result<Reader> {
        let read = &self.read;
        query_deadline(read.started, read.timeout)?;
        let (mut query, schema) = self.bind(columns)?;
        if let Some(fetch) = fetch {
            read.counters.bounded_scans.fetch_add(1, Ordering::Relaxed);
            query.limit = query.limit.min(fetch);
        }
        let candidates = pushdown::select(self, &mut query, filters)?;
        if candidates.is_none() {
            read.counters.ordered_scans.fetch_add(1, Ordering::Relaxed);
        }
        let security = read
            .guard
            .as_ref()
            .map(|g| g.bind(&mut query))
            .transpose()?;
        let memory = &read.db.query_result_memory;
        let tenant = read.tenant.as_str().to_owned();
        let session = StreamingSession {
            _metadata_memory: memory.retain_serialized(&(&tenant, &query))?,
            _cursor_memory: memory.retain_bytes(
                2 * (MAX_LOGICAL_ID_BYTES
                    + mem::size_of::<String>()
                    + IDENTITY_ALLOCATION_OVERHEAD),
            )?,
            tenant,
            tenant_id: read.tenant.clone(),
            query,
            plan_digest: String::new(),
            physical_plan_digest: String::new(),
            authority: read.authority.clone(),
            identities: read.identities.clone(),
            candidates,
            sql_scan: Some(ScanScope { read: read.clone() }),
            relationship_targets: None,
            security,
            started: read.started,
            deadline: read.timeout,
            max_scan_rows: read.maximum,
            max_expanded_edges: 0,
            page_rows: read
                .db
                .config
                .query_pages
                .maximum_page_rows
                .min(AUTHORITY_BATCH_ROWS),
        };
        Ok(Reader {
            db: read.db.clone(),
            session,
            schema,
            count_only: columns.is_empty(),
            done: fetch == Some(0),
            progress: Progress {
                after: None,
                relationship: None,
                scanned: 0,
                skipped: 0,
                emitted: 0,
                ordered_identity_candidates: 0,
                authority_point_reads: 0,
                authority_point_batch_calls: 0,
            },
        })
    }
}

impl sql::Snapshot for Relation {
    fn visibility_point(&self) -> Option<(sql::VisibilityDomain, i64)> {
        if self.read.guard.is_some() {
            return None;
        }
        let domain = match self.entity {
            EntityKind::Claim => sql::VisibilityDomain::Claims,
            EntityKind::Resource => sql::VisibilityDomain::Resources,
            EntityKind::Evidence => return None,
        };
        Some((domain, self.read.valid_time))
    }

    fn ordered_identity(&self) -> bool {
        self.read.guard.is_none()
    }
    fn open(&self, columns: &[usize], id: Option<&str>) -> sql::Result<sql::Pages> {
        let filters = id.map(|id| sql::Predicate {
            field: "id".to_owned(),
            condition: sql::Condition::Compare(
                sql::Comparison::Equal,
                sql::Literal::Text(id.to_owned()),
            ),
        });
        self.open_scan(columns, filters.as_slice(), None)
    }

    fn open_scan(
        &self,
        columns: &[usize],
        filters: &[sql::Predicate],
        fetch: Option<usize>,
    ) -> sql::Result<sql::Pages> {
        Ok(Box::new(
            self.reader(columns, filters, fetch).map_err(external)?,
        ))
    }
}

struct Reader {
    db: Arc<Database>,
    session: StreamingSession,
    schema: QueryBatchSchema,
    progress: Progress,
    count_only: bool,
    done: bool,
}

impl Reader {
    fn page(&mut self) -> Result<Option<RecordBatch>> {
        let session = &self.session;
        let mut collector = result_memory::QueryPageRowCollector::new(
            &session.query,
            session.page_rows,
            &self.db.query_result_memory,
        )?;
        if self.count_only {
            collector.count_visible();
        } else if session.security.is_none() {
            collector.start_direct(&self.schema, session.page_rows)?;
        }
        let previous = self.progress.authority_point_batch_calls;
        self.done = scan_page(
            &self.db,
            session,
            session.started,
            &mut self.progress,
            &mut collector,
        )
        .map_err(|failure| failure.error)?;
        self.done |= self.progress.emitted >= session.query.limit;
        let counters = &session
            .sql_scan
            .as_ref()
            .expect("SQL reader has a scan scope")
            .read
            .counters;
        counters.authority_batches.fetch_add(
            self.progress.authority_point_batch_calls - previous,
            Ordering::Relaxed,
        );
        if collector.len() == 0 && self.done {
            return Ok(None);
        }
        if self.count_only {
            let rows = collector.len();
            counters.count_only_rows.fetch_add(rows, Ordering::Relaxed);
            let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
            return RecordBatch::try_new_with_options(
                Arc::new(arrow_schema::Schema::empty()),
                vec![],
                &options,
            )
            .map(Some)
            .map_err(|_| Error::Corruption {
                offset: 0,
                reason: "empty SQL projection failed".into(),
            });
        }
        if let Some(batch) = collector.take_direct()? {
            counters
                .direct_rows
                .fetch_add(batch.num_rows(), Ordering::Relaxed);
            return Ok(Some(batch));
        }
        let (rows, _memory) = collector.finish();
        self.schema.encode(&rows).map(Some)
    }
}

impl Iterator for Reader {
    type Item = sql::Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        self.page().map_err(external).transpose()
    }
}

impl Read {
    fn capture(
        db: Arc<Database>,
        scope: (TenantId, Option<u64>, Option<Arc<guard::Guard>>),
        valid_time: i64,
        started: Instant,
        limits: sql::Limits,
        maximum: usize,
    ) -> Result<Arc<Self>> {
        let (tenant, snapshot, guard) = scope;
        query_deadline(started, limits.timeout)?;
        let bytes = limits.input_bytes + limits.execution_bytes;
        let lease = db.query_result_memory.retain_bytes(bytes).or_else(|_| {
            db.visibility_cache.evict();
            db.query_result_memory.retain_bytes(bytes)
        })?;
        let (head, identities) = {
            let state = db.state.read().map_err(lock_error)?;
            let head = state.commit_seq;
            (
                head,
                db.ordered_identities
                    .capture(CommitSeq(head))
                    .map_err(ordered_index_error)?,
            )
        };
        let snapshot = snapshot.unwrap_or(head);
        let authority = AuthorityRepository::capture_authority(&db.storage, head, snapshot)?;
        Ok(Arc::new(Self {
            guard,
            db,
            tenant,
            authority: authority.into(),
            identities: identities.into(),
            snapshot,
            valid_time,
            started,
            timeout: limits.timeout,
            maximum,
            scanned: AtomicUsize::new(0),
            counters: Counters::default(),
            _lease: lease,
        }))
    }
}

impl Database {
    /// Run a read-only SQL statement as a trusted embedded caller. This is
    /// equivalent to direct tenant-scoped reads, not an object-policy API.
    pub async fn query_sql(
        self: &Arc<Self>,
        tenant: &str,
        request: &SqlRequest,
    ) -> Result<SqlResponse> {
        self.execute_sql(tenant, request, None).await
    }

    async fn execute_sql(
        self: &Arc<Self>,
        tenant: &str,
        request: &SqlRequest,
        guard: Option<Arc<guard::Guard>>,
    ) -> Result<SqlResponse> {
        let started = Instant::now();
        let observation = self.observe_query(query_observation::Operation::Sql, started);
        let result = self.run_sql(tenant, request, guard, started).await;
        observation.complete(result.as_ref().map(|response| {
            query_observation::Work {
                output: response
                    .output
                    .batches
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum(),
                scanned: response.scanned_rows,
                ..Default::default()
            }
        }));
        result
    }

    async fn run_sql(
        self: &Arc<Self>,
        tenant: &str,
        request: &SqlRequest,
        guard: Option<Arc<guard::Guard>>,
        started: Instant,
    ) -> Result<SqlResponse> {
        if !(1..=10_000_000).contains(&request.max_scan_rows)
            || !(1..=10_000).contains(&request.max_rows)
            || !(1..=30_000).contains(&request.deadline_ms)
            || request.sql.is_empty()
            || request.sql.len() > 16 * 1024
        {
            return Err(Error::InvalidInput("invalid SQL query limits".into()));
        }
        let tenant = TenantId::parse(tenant).map_err(|_| Error::Unauthorized)?;
        let valid_time = request.valid_time.unwrap_or_else(now_millis);
        let snapshot = request.snapshot_seq;
        let maximum = request.max_scan_rows;
        let limits = sql::Limits {
            input_bytes: 32 << 20,
            execution_bytes: 32 << 20,
            output_bytes: 4 << 20,
            output_rows: request.max_rows,
            max_joins: if guard.is_some() { 0 } else { 2 },
            timeout: Duration::from_millis(request.deadline_ms),
        };
        let lease = self.query_result_memory.retain_bytes(limits.output_bytes)?;
        let db = self.clone();
        let capture = tokio::task::spawn_blocking(move || {
            Read::capture(
                db,
                (tenant, snapshot, guard),
                valid_time,
                started,
                limits,
                maximum,
            )
        });
        let read = tokio::time::timeout(limits.timeout, capture)
            .await
            .map_err(|_| Error::DeadlineExceeded)?
            .map_err(|_| Error::Conflict("SQL snapshot worker failed".into()))??;
        let mut tables = vec![
            Relation::table(read.clone(), EntityKind::Claim, &request.claim_attributes)?,
            Relation::table(
                read.clone(),
                EntityKind::Resource,
                &request.resource_attributes,
            )?,
        ];
        if let Some(scope) = &request.graph {
            tables.push(graph::table(read.clone(), scope)?);
        }
        let retrieval = request
            .retrieval
            .as_ref()
            .map(|request| retrieval::prepare(read.clone(), request))
            .transpose()?;
        let timeout = limits
            .timeout
            .checked_sub(started.elapsed())
            .ok_or(Error::DeadlineExceeded)?;
        let source = read.guard.is_none().then(|| {
            Arc::new(visibility::Intervals(read.clone())) as Arc<dyn sql::VisibilitySource>
        });
        let output = sql::query_with_analysis(
            &request.sql,
            tables,
            sql::Limits { timeout, ..limits },
            source,
            retrieval
                .as_ref()
                .map(|s| s.clone() as Arc<dyn sql::RetrievalSource>),
            if read.guard.is_none() {
                sql::Analysis::Enabled
            } else {
                sql::Analysis::Disabled
            },
        )
        .await
        .map_err(sql_error)?;
        query_deadline(started, limits.timeout)?;
        Ok(SqlResponse {
            snapshot_seq: read.snapshot,
            valid_time,
            retrieval: retrieval.and_then(|r| r.info()),
            scanned_rows: read.scanned.load(Ordering::Relaxed),
            scan_metrics: read.counters.snapshot(),
            output,
            _lease: lease,
        })
    }
}
