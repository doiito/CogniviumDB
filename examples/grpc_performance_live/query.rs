use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use blake3::Hasher;
use cognivium_client::{
    Client, ClientConfig, ClientError, Endpoint, GrpcClientOptions, GrpcQueryClient,
    GrpcQueryExecution, GrpcStatus, GrpcStreamOptions, RequestContext, RequestOptions,
};
use cognivium_strict_json::parse_strict_json;
use serde_json::{Value, json};

use super::metrics::{read_metrics, wait_for_clean};
use super::model::{Arm, WorkloadOutput, WorkloadSpec};
use super::process::ProcessSampler;
use super::scenario::Scenario;
use crate::{LiveError, LiveResult};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
const GRPC_TOTAL_TIMEOUT: Duration = Duration::from_secs(30);
const MAXIMUM_PAGE_BYTES: usize = 4 * 1024 * 1024;
const MAXIMUM_STREAM_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug)]
enum QueryClient {
    Http(Box<Client>),
    Grpc(Arc<GrpcQueryClient>),
}

#[derive(Debug)]
pub(crate) struct PerformanceClients {
    query: Arc<QueryClient>,
    metrics: Client,
    daemon_pid: u32,
}

#[derive(Debug)]
struct QueryObservation {
    ordinal: usize,
    latency_ns: u64,
    rows: usize,
    pages: usize,
    payload_bytes: usize,
    wire_bytes: usize,
    digest: [u8; 32],
}

#[derive(Debug)]
struct HttpPage {
    rows: Vec<Value>,
    continuation: Option<String>,
    complete: bool,
}

struct AggregateInput {
    specification: WorkloadSpec,
    observations: Vec<QueryObservation>,
    elapsed_ns: u64,
    consumer: super::process::ProcessMetrics,
    daemon: super::process::ProcessMetrics,
    daemon_query: super::model::DaemonQueryMetrics,
    reconnects: u64,
}

impl PerformanceClients {
    pub(crate) async fn connect(scenario: &Scenario) -> LiveResult<Self> {
        let config = ClientConfig::builder(&scenario.base_url, &scenario.bearer_token)
            .connect_timeout(Duration::from_secs(10))
            .request_timeout(REQUEST_TIMEOUT)
            .max_request_bytes(64 * 1024)
            .max_response_bytes(MAXIMUM_PAGE_BYTES)
            .server_ca_file(&scenario.server_ca_file)
            .client_certificate_file(&scenario.client_certificate_file)
            .client_private_key_file(&scenario.client_private_key_file)
            .server_name(&scenario.server_name)
            .user_agent("cognivium-grpc-performance/1")
            .build()
            .map_err(|_| LiveError::new("client-config"))?;
        let metrics = Client::new(config.clone()).map_err(|_| LiveError::new("metrics-client"))?;
        let query = match scenario.arm {
            Arm::Http => QueryClient::Http(Box::new(metrics.clone())),
            Arm::Grpc => QueryClient::Grpc(Arc::new(
                GrpcQueryClient::connect(
                    config,
                    GrpcClientOptions::default().with_max_concurrent_streams(16),
                )
                .await
                .map_err(|_| LiveError::new("grpc-connect"))?,
            )),
        };
        Ok(Self {
            query: Arc::new(query),
            metrics,
            daemon_pid: scenario.daemon_pid,
        })
    }

    pub(crate) async fn warm_up(&self) -> LiveResult<()> {
        let _ = read_metrics(&self.metrics).await?;
        let small = WorkloadSpec::all()[0];
        let observation = execute_query(self.query.clone(), small, 0).await?;
        validate_query(&observation, small)?;
        self.prepare_concurrency().await?;
        Ok(())
    }

    async fn prepare_concurrency(&self) -> LiveResult<()> {
        let pool = concurrent_warm_up();
        for observation in run_queries(self.query.clone(), pool).await? {
            validate_query(&observation, pool)?;
        }
        let _ = wait_for_clean(&self.metrics).await?;
        Ok(())
    }

    pub(crate) async fn run_workload(
        &self,
        specification: WorkloadSpec,
    ) -> LiveResult<WorkloadOutput> {
        if requires_concurrent_prepare(specification) {
            self.prepare_concurrency().await?;
        }
        let before = wait_for_clean(&self.metrics).await?;
        let sampler = ProcessSampler::start(self.daemon_pid)?;
        let started = Instant::now();
        let observations = run_queries(self.query.clone(), specification).await?;
        let elapsed_ns = nanoseconds(started.elapsed())?;
        let processes = sampler.finish().await?;
        let after = wait_for_clean(&self.metrics).await?;
        let daemon_query = after.query_delta(&before)?;
        let reconnects = after.reconnects(&before)?;

        let fresh = execute_query(self.query.clone(), WorkloadSpec::all()[0], 0).await?;
        validate_query(&fresh, WorkloadSpec::all()[0])?;
        let _ = wait_for_clean(&self.metrics).await?;

        aggregate(AggregateInput {
            specification,
            observations,
            elapsed_ns,
            consumer: processes.consumer,
            daemon: processes.daemon,
            daemon_query,
            reconnects,
        })
    }

    pub(crate) async fn close(self) -> LiveResult<()> {
        if let QueryClient::Grpc(client) = self.query.as_ref() {
            client
                .close()
                .await
                .map_err(|_| LiveError::new("grpc-close"))?;
        }
        Ok(())
    }
}

fn concurrent_warm_up() -> WorkloadSpec {
    let mut pool = WorkloadSpec::all()[0];
    pool.queries = 16;
    pool.concurrency = 16;
    pool
}

const fn requires_concurrent_prepare(specification: WorkloadSpec) -> bool {
    specification.concurrency > 1
}

async fn run_queries(
    client: Arc<QueryClient>,
    specification: WorkloadSpec,
) -> LiveResult<Vec<QueryObservation>> {
    let mut observations = Vec::with_capacity(specification.queries);
    if specification.concurrency == 1 {
        for ordinal in 0..specification.queries {
            observations.push(execute_query(client.clone(), specification, ordinal).await?);
        }
        return Ok(observations);
    }
    if !specification
        .queries
        .is_multiple_of(specification.concurrency)
    {
        return Err(LiveError::new("workload-shape"));
    }
    for first in (0..specification.queries).step_by(specification.concurrency) {
        let mut tasks = Vec::with_capacity(specification.concurrency);
        for offset in 0..specification.concurrency {
            let query = client.clone();
            tasks.push(tokio::spawn(async move {
                execute_query(query, specification, first + offset).await
            }));
        }
        for task in tasks {
            observations.push(task.await.map_err(|_| LiveError::new("query-task"))??);
        }
    }
    observations.sort_by_key(|observation| observation.ordinal);
    Ok(observations)
}

async fn execute_query(
    client: Arc<QueryClient>,
    specification: WorkloadSpec,
    ordinal: usize,
) -> LiveResult<QueryObservation> {
    match client.as_ref() {
        QueryClient::Http(client) => execute_http(client.as_ref(), specification, ordinal).await,
        QueryClient::Grpc(client) => execute_grpc(client, specification, ordinal).await,
    }
}

async fn execute_http(
    client: &Client,
    specification: WorkloadSpec,
    ordinal: usize,
) -> LiveResult<QueryObservation> {
    let started = Instant::now();
    let mut request = Some(initial_request(specification));
    let mut continuations = HashSet::new();
    let mut hasher = query_hasher(specification);
    let mut rows = 0usize;
    let mut pages = 0usize;
    let mut payload_bytes = 0usize;
    let mut wire_bytes = 0usize;
    loop {
        let body = request
            .take()
            .ok_or_else(|| LiveError::new("http-pagination"))?;
        let response = client
            .execute_with_context(
                &Endpoint::query_page(),
                Some(&body),
                RequestOptions::default(),
                query_context(),
            )
            .await
            .map_err(|_| LiveError::new("http-query"))?;
        wire_bytes = wire_bytes
            .checked_add(response.body().len())
            .ok_or_else(|| LiveError::new("query-overflow"))?;
        let page = decode_http_page(response.body())?;
        pages += 1;
        consume_rows(
            &page.rows,
            specification,
            &mut rows,
            &mut payload_bytes,
            &mut hasher,
        )?;
        match (page.complete, page.continuation) {
            (true, None) => break,
            (false, Some(continuation)) if continuations.insert(continuation.clone()) => {
                request = Some(json!({"continuation": continuation}));
            }
            _ => return Err(LiveError::new("http-pagination")),
        }
    }
    Ok(QueryObservation {
        ordinal,
        latency_ns: nanoseconds(started.elapsed())?,
        rows,
        pages,
        payload_bytes,
        wire_bytes,
        digest: *hasher.finalize().as_bytes(),
    })
}

async fn execute_grpc(
    client: &GrpcQueryClient,
    specification: WorkloadSpec,
    ordinal: usize,
) -> LiveResult<QueryObservation> {
    let started = Instant::now();
    let mut stream = client
        .stream_pages(&query(specification), grpc_options(specification)?)
        .await
        .map_err(|error| grpc_query_error(&error))?;
    let mut hasher = query_hasher(specification);
    let mut rows = 0usize;
    let mut pages = 0usize;
    let mut payload_bytes = 0usize;
    let mut wire_bytes = 0usize;
    while let Some(page) = stream
        .next_page()
        .await
        .map_err(|error| grpc_query_error(&error))?
    {
        pages += 1;
        wire_bytes = wire_bytes
            .checked_add(page.application_wire_bytes())
            .ok_or_else(|| LiveError::new("query-overflow"))?;
        consume_rows(
            page.rows(),
            specification,
            &mut rows,
            &mut payload_bytes,
            &mut hasher,
        )?;
    }
    stream
        .close()
        .await
        .map_err(|_| LiveError::new("grpc-close"))?;
    Ok(QueryObservation {
        ordinal,
        latency_ns: nanoseconds(started.elapsed())?,
        rows,
        pages,
        payload_bytes,
        wire_bytes,
        digest: *hasher.finalize().as_bytes(),
    })
}

fn grpc_options(specification: WorkloadSpec) -> LiveResult<GrpcStreamOptions> {
    Ok(GrpcStreamOptions::default()
        .purpose("research")
        .workspace("space-a")
        .page_rows(
            u32::try_from(specification.page_rows).map_err(|_| LiveError::new("workload-shape"))?,
        )
        .execution(GrpcQueryExecution::Materialized)
        .max_pages(
            specification
                .rows_per_query
                .div_ceil(specification.page_rows)
                + 1,
        )
        .max_rows(specification.rows_per_query)
        .max_stream_bytes(MAXIMUM_STREAM_BYTES)
        .total_timeout(GRPC_TOTAL_TIMEOUT))
}

fn grpc_query_error(error: &ClientError) -> LiveError {
    let class = match error {
        ClientError::DeadlineExceeded => "grpc-query-deadline",
        ClientError::GrpcServer(error) => grpc_status_class(error.status()),
        ClientError::Configuration(_) | ClientError::InvalidRequest(_) => "grpc-query-request",
        ClientError::Cancelled => "grpc-query-cancelled",
        ClientError::Transport { .. } => "grpc-query-transport",
        ClientError::ResponseTooLarge { .. } | ClientError::RequestTooLarge { .. } => {
            "grpc-query-bound"
        }
        ClientError::Protocol(_) | ClientError::Json(_) => "grpc-query-protocol",
        ClientError::Server(_) => "grpc-query-server",
    };
    LiveError::new(class)
}

const fn grpc_status_class(status: GrpcStatus) -> &'static str {
    match status {
        GrpcStatus::InvalidArgument | GrpcStatus::OutOfRange => "grpc-query-request",
        GrpcStatus::DeadlineExceeded => "grpc-query-deadline",
        GrpcStatus::NotFound => "grpc-query-not-found",
        GrpcStatus::PermissionDenied | GrpcStatus::Unauthenticated => "grpc-query-authorization",
        GrpcStatus::ResourceExhausted => "grpc-query-resource",
        GrpcStatus::FailedPrecondition => "grpc-query-precondition",
        GrpcStatus::Unimplemented => "grpc-query-unimplemented",
        GrpcStatus::Internal | GrpcStatus::DataLoss => "grpc-query-internal",
        GrpcStatus::Unavailable => "grpc-query-unavailable",
        GrpcStatus::Cancelled => "grpc-query-cancelled",
        GrpcStatus::Unknown | GrpcStatus::AlreadyExists | GrpcStatus::Aborted => {
            "grpc-query-server"
        }
    }
}

fn initial_request(specification: WorkloadSpec) -> Value {
    json!({
        "query": query(specification),
        "page_rows": specification.page_rows,
        "execution": "materialized"
    })
}

fn query(specification: WorkloadSpec) -> Value {
    json!({
        "cypher": specification.cypher,
        "max_rows": specification.rows_per_query,
        "max_scan_rows": 4096,
        "deadline_ms": 30000
    })
}

fn query_context() -> RequestContext {
    RequestContext::default()
        .purpose("research")
        .workspace("space-a")
}

fn decode_http_page(bytes: &[u8]) -> LiveResult<HttpPage> {
    let value = parse_strict_json(bytes, MAXIMUM_PAGE_BYTES, 64, 1_000_000)
        .map_err(|_| LiveError::new("http-page"))?;
    let object = value
        .as_object()
        .ok_or_else(|| LiveError::new("http-page"))?;
    let rows = object
        .get("rows")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| LiveError::new("http-page"))?;
    let continuation = match object.get("continuation") {
        Some(Value::Null) => None,
        Some(Value::String(value)) if !value.is_empty() => Some(value.clone()),
        _ => return Err(LiveError::new("http-page")),
    };
    let complete = object
        .get("complete")
        .and_then(Value::as_bool)
        .ok_or_else(|| LiveError::new("http-page"))?;
    Ok(HttpPage {
        rows,
        continuation,
        complete,
    })
}

fn consume_rows(
    values: &[Value],
    specification: WorkloadSpec,
    rows: &mut usize,
    payload_bytes: &mut usize,
    hasher: &mut Hasher,
) -> LiveResult<()> {
    for value in values {
        let object = value
            .as_object()
            .filter(|object| object.len() == 2)
            .ok_or_else(|| LiveError::new("query-row"))?;
        let id = object
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| resource_id_matches_row(id, *rows))
            .ok_or_else(|| LiveError::new("query-row"))?;
        let payload = object
            .get(specification.column)
            .and_then(Value::as_str)
            .filter(|payload| payload.len() == specification.payload_bytes_per_row)
            .ok_or_else(|| LiveError::new("query-row"))?;
        hasher.update(
            &u64::try_from(*rows)
                .map_err(|_| LiveError::new("query-overflow"))?
                .to_be_bytes(),
        );
        hasher.update(id.as_bytes());
        hasher.update(payload.as_bytes());
        *rows = rows
            .checked_add(1)
            .ok_or_else(|| LiveError::new("query-overflow"))?;
        *payload_bytes = payload_bytes
            .checked_add(payload.len())
            .ok_or_else(|| LiveError::new("query-overflow"))?;
    }
    Ok(())
}

fn resource_id_matches_row(id: &str, row: usize) -> bool {
    let bytes = id.as_bytes();
    if bytes.len() != 13 || &bytes[..9] != b"resource-" || row > 9_999 {
        return false;
    }
    let mut ordinal = 0usize;
    for digit in &bytes[9..] {
        if !digit.is_ascii_digit() {
            return false;
        }
        ordinal = ordinal * 10 + usize::from(*digit - b'0');
    }
    ordinal == row
}

fn query_hasher(specification: WorkloadSpec) -> Hasher {
    let mut hasher = Hasher::new();
    hasher.update(b"cognivium.grpc-performance-query.v1\0");
    hasher.update(specification.name.as_bytes());
    hasher
}

fn validate_query(observation: &QueryObservation, specification: WorkloadSpec) -> LiveResult<()> {
    if observation.rows != specification.rows_per_query
        || observation.pages
            != specification
                .rows_per_query
                .div_ceil(specification.page_rows)
        || observation.payload_bytes
            != specification.rows_per_query * specification.payload_bytes_per_row
        || observation.wire_bytes < observation.payload_bytes
        || observation.latency_ns == 0
    {
        return Err(LiveError::new("query-oracle"));
    }
    Ok(())
}

fn validate_daemon_oracle(
    daemon: &super::model::DaemonQueryMetrics,
    pages: u64,
    completed_queries: u64,
    payload_bytes: u64,
    wire_bytes: u64,
    reconnects: u64,
) -> LiveResult<()> {
    if daemon.encoded_responses < pages {
        return Err(LiveError::new("daemon-pages-low"));
    }
    if daemon.encoded_responses > pages {
        return Err(LiveError::new("daemon-pages-high"));
    }
    if daemon.issued_sessions != completed_queries {
        return Err(LiveError::new("daemon-sessions"));
    }
    let expected_tokens = pages
        .checked_sub(completed_queries)
        .ok_or_else(|| LiveError::new("daemon-tokens"))?;
    if daemon.issued_tokens < expected_tokens {
        return Err(LiveError::new("daemon-tokens-low"));
    }
    if daemon.issued_tokens > expected_tokens {
        return Err(LiveError::new("daemon-tokens-high"));
    }
    if daemon.encoded_bytes < payload_bytes {
        return Err(LiveError::new("daemon-bytes-low"));
    }
    if daemon.encoded_bytes > wire_bytes {
        return Err(LiveError::new("daemon-bytes-high"));
    }
    if reconnects != 0 {
        return Err(LiveError::new("daemon-reconnect"));
    }
    Ok(())
}

fn aggregate(input: AggregateInput) -> LiveResult<WorkloadOutput> {
    let AggregateInput {
        specification,
        observations,
        elapsed_ns,
        consumer,
        daemon,
        daemon_query,
        reconnects,
    } = input;
    if observations.len() != specification.queries {
        return Err(LiveError::new("workload-oracle"));
    }
    let mut seen = BTreeSet::new();
    let mut latencies_ns = Vec::with_capacity(observations.len());
    let mut rows = 0usize;
    let mut pages = 0usize;
    let mut payload_bytes = 0usize;
    let mut wire_bytes = 0usize;
    let mut oracle = Hasher::new();
    oracle.update(b"cognivium.grpc-performance-workload.v1\0");
    oracle.update(specification.name.as_bytes());
    for observation in observations {
        validate_query(&observation, specification)?;
        if !seen.insert(observation.ordinal) {
            return Err(LiveError::new("workload-oracle"));
        }
        oracle.update(
            &u64::try_from(observation.ordinal)
                .map_err(|_| LiveError::new("query-overflow"))?
                .to_be_bytes(),
        );
        oracle.update(&observation.digest);
        latencies_ns.push(observation.latency_ns);
        rows = checked_sum(rows, observation.rows)?;
        pages = checked_sum(pages, observation.pages)?;
        payload_bytes = checked_sum(payload_bytes, observation.payload_bytes)?;
        wire_bytes = checked_sum(wire_bytes, observation.wire_bytes)?;
    }
    if seen != (0..specification.queries).collect()
        || rows != specification.expected_rows()
        || pages != specification.expected_pages()
        || payload_bytes != specification.expected_payload_bytes()
        || elapsed_ns < latencies_ns.iter().copied().max().unwrap_or(0)
    {
        return Err(LiveError::new("workload-oracle"));
    }
    let rows = usize_to_u64(rows)?;
    let pages = usize_to_u64(pages)?;
    let payload_bytes = usize_to_u64(payload_bytes)?;
    let wire_bytes = usize_to_u64(wire_bytes)?;
    let completed_queries = usize_to_u64(specification.queries)?;
    validate_daemon_oracle(
        &daemon_query,
        pages,
        completed_queries,
        payload_bytes,
        wire_bytes,
        reconnects,
    )?;
    Ok(WorkloadOutput {
        latencies_ns,
        elapsed_ns,
        completed_queries,
        rows,
        pages,
        payload_bytes,
        wire_bytes,
        consumer,
        daemon,
        daemon_query,
        errors: 0,
        deadline_misses: 0,
        retries: 0,
        reconnects,
        ownership_clean: true,
        fresh_query: true,
        oracle_digest: oracle.finalize().to_hex().to_string(),
    })
}

fn checked_sum(left: usize, right: usize) -> LiveResult<usize> {
    left.checked_add(right)
        .ok_or_else(|| LiveError::new("query-overflow"))
}

fn nanoseconds(duration: Duration) -> LiveResult<u64> {
    u64::try_from(duration.as_nanos()).map_err(|_| LiveError::new("time-overflow"))
}

fn usize_to_u64(value: usize) -> LiveResult<u64> {
    u64::try_from(value).map_err(|_| LiveError::new("query-overflow"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn daemon_metrics() -> super::super::model::DaemonQueryMetrics {
        super::super::model::DaemonQueryMetrics {
            encoded_responses: 10,
            encoded_bytes: 1_000,
            issued_sessions: 2,
            issued_tokens: 8,
        }
    }

    #[test]
    fn daemon_oracle_failures_are_exact_low_cardinality_and_ordered() {
        assert!(validate_daemon_oracle(&daemon_metrics(), 10, 2, 900, 1_100, 0).is_ok());

        let mut pages = daemon_metrics();
        pages.encoded_responses = 9;
        let mut pages_high = daemon_metrics();
        pages_high.encoded_responses = 11;
        let mut sessions = daemon_metrics();
        sessions.issued_sessions = 1;
        let mut tokens_low = daemon_metrics();
        tokens_low.issued_tokens = 7;
        let mut tokens_high = daemon_metrics();
        tokens_high.issued_tokens = 9;
        let mut bytes_low = daemon_metrics();
        bytes_low.encoded_bytes = 899;
        let mut bytes_high = daemon_metrics();
        bytes_high.encoded_bytes = 1_101;
        for (expected, metrics, reconnects) in [
            ("daemon-pages-low", pages, 0),
            ("daemon-pages-high", pages_high, 0),
            ("daemon-sessions", sessions, 0),
            ("daemon-tokens-low", tokens_low, 0),
            ("daemon-tokens-high", tokens_high, 0),
            ("daemon-bytes-low", bytes_low, 0),
            ("daemon-bytes-high", bytes_high, 0),
            ("daemon-reconnect", daemon_metrics(), 1),
        ] {
            assert_eq!(
                validate_daemon_oracle(&metrics, 10, 2, 900, 1_100, reconnects)
                    .unwrap_err()
                    .class,
                expected
            );
        }

        let mut multiple = daemon_metrics();
        multiple.encoded_responses = 9;
        multiple.issued_sessions = 1;
        assert_eq!(
            validate_daemon_oracle(&multiple, 10, 2, 900, 1_100, 1)
                .unwrap_err()
                .class,
            "daemon-pages-low"
        );
        let mut token_underflow = daemon_metrics();
        token_underflow.encoded_responses = 1;
        token_underflow.issued_sessions = 2;
        assert_eq!(
            validate_daemon_oracle(&token_underflow, 1, 2, 0, 1_100, 0)
                .unwrap_err()
                .class,
            "daemon-tokens"
        );
        let mut token_and_bytes = daemon_metrics();
        token_and_bytes.issued_tokens = 7;
        token_and_bytes.encoded_bytes = 899;
        assert_eq!(
            validate_daemon_oracle(&token_and_bytes, 10, 2, 900, 1_100, 0)
                .unwrap_err()
                .class,
            "daemon-tokens-low"
        );
    }

    #[test]
    fn http_page_and_rows_are_validated_fail_closed() {
        let page = decode_http_page(
            br#"{"rows":[{"id":"resource-0000","attr.small":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}],"continuation":null,"complete":true}"#,
        )
        .unwrap();
        let specification = WorkloadSpec::all()[0];
        let mut rows = 0;
        let mut bytes = 0;
        let mut hasher = query_hasher(specification);
        consume_rows(
            &page.rows,
            specification,
            &mut rows,
            &mut bytes,
            &mut hasher,
        )
        .unwrap();
        assert_eq!(rows, 1);
        assert_eq!(bytes, 32);
        assert!(page.complete);
        assert!(page.continuation.is_none());

        assert!(decode_http_page(br#"{"rows":[],"complete":true}"#).is_err());
        assert!(
            decode_http_page(
                br#"{"rows":[],"continuation":null,"continuation":"x","complete":true}"#
            )
            .is_err()
        );
        assert!(
            consume_rows(
                &[json!({"id": "resource-0000", "attr.small": "short"})],
                specification,
                &mut 0,
                &mut 0,
                &mut query_hasher(specification),
            )
            .is_err()
        );
    }

    #[test]
    fn workload_shapes_are_exact_and_bounded() {
        let [small, wide, multiplex] = WorkloadSpec::all();
        assert_eq!((small.expected_rows(), small.expected_pages()), (768, 768));
        assert_eq!(
            (wide.expected_rows(), wide.expected_pages()),
            (65_536, 1_024)
        );
        assert_eq!(
            (multiplex.expected_rows(), multiplex.expected_pages()),
            (524_288, 8_192)
        );
        assert_eq!(wide.expected_payload_bytes(), 268_435_456);
        assert_eq!(multiplex.expected_payload_bytes(), 134_217_728);
        let warm_up = concurrent_warm_up();
        assert_eq!((warm_up.queries, warm_up.concurrency), (16, 16));
        assert_eq!(warm_up.rows_per_query, small.rows_per_query);
        assert_eq!(warm_up.page_rows, small.page_rows);
        assert!(!requires_concurrent_prepare(small));
        assert!(!requires_concurrent_prepare(wide));
        assert!(requires_concurrent_prepare(multiplex));
        for specification in WorkloadSpec::all() {
            cognivium_query::compile(
                specification.cypher,
                &std::collections::BTreeMap::new(),
                1,
                0,
                specification.rows_per_query,
            )
            .unwrap();
            assert_eq!(query(specification)["deadline_ms"], 30_000);
            assert_eq!(query(specification)["max_scan_rows"], 4_096);
            assert_eq!(
                grpc_options(specification).unwrap().total_timeout_value(),
                Some(Duration::from_secs(30))
            );
        }
        assert_eq!(
            grpc_query_error(&ClientError::DeadlineExceeded).class,
            "grpc-query-deadline"
        );
        assert_eq!(
            grpc_query_error(&ClientError::Protocol("invalid".to_owned())).class,
            "grpc-query-protocol"
        );
        assert_eq!(
            grpc_status_class(GrpcStatus::FailedPrecondition),
            "grpc-query-precondition"
        );
        assert_eq!(
            grpc_status_class(GrpcStatus::Unavailable),
            "grpc-query-unavailable"
        );
        assert_eq!(
            grpc_status_class(GrpcStatus::Internal),
            "grpc-query-internal"
        );
    }
}
