use std::collections::BTreeSet;
use std::path::Path;
use std::time::{Duration, Instant};

use cognivium_client::{
    ClientConfig, ClientError, GrpcClientOptions, GrpcQueryClient, GrpcQueryExecution,
    GrpcQueryPage, GrpcStatus, GrpcStreamOptions,
};
use cognivium_private_file::read_private_bytes;
use cognivium_strict_json::parse_strict_json;
use serde_json::{Map, Value, json};

const MAXIMUM_SCENARIO_BYTES: u64 = 16 * 1024;

struct Scenario {
    base_url: String,
    bearer_token: String,
    client_certificate_file: String,
    client_private_key_file: String,
    expected_statuses: BTreeSet<String>,
    mode: String,
    server_ca_file: String,
}

#[tokio::main]
async fn main() {
    let result = run().await;
    match result {
        Ok(mode) => println!("RUST GRPC LIVE PASS: {mode}"),
        Err(error) => {
            eprintln!("RUST GRPC LIVE FAIL: {}", classify(&error));
            std::process::exit(1);
        }
    }
}

async fn run() -> Result<String, ClientError> {
    let path = std::env::args_os()
        .nth(1)
        .filter(|_| std::env::args_os().nth(2).is_none())
        .ok_or_else(|| ClientError::InvalidRequest("live scenario is invalid".into()))?;
    let scenario = read_scenario(Path::new(&path))?;
    let config = ClientConfig::builder(&scenario.base_url, &scenario.bearer_token)
        .request_timeout(Duration::from_secs(10))
        .server_ca_file(&scenario.server_ca_file)
        .client_certificate_file(&scenario.client_certificate_file)
        .client_private_key_file(&scenario.client_private_key_file)
        .server_name("localhost")
        .build()?;
    match scenario.mode.as_str() {
        "positive" => positive(config).await?,
        "cancel" => cancel(config).await?,
        "reject" => reject(config, &scenario.expected_statuses).await?,
        _ => return Err(ClientError::InvalidRequest("unsupported live mode".into())),
    }
    Ok(scenario.mode)
}

fn read_scenario(path: &Path) -> Result<Scenario, ClientError> {
    let snapshot = read_private_bytes(path, "Rust gRPC live scenario", MAXIMUM_SCENARIO_BYTES)
        .map_err(|_| ClientError::InvalidRequest("live scenario is invalid".into()))?;
    let value = parse_strict_json(&snapshot.bytes, MAXIMUM_SCENARIO_BYTES as usize, 8, 64)
        .map_err(|_| ClientError::InvalidRequest("live scenario is invalid".into()))?;
    let object = value
        .as_object()
        .ok_or_else(|| ClientError::InvalidRequest("live scenario is invalid".into()))?;
    let actual = object.keys().map(String::as_str).collect::<BTreeSet<_>>();
    let expected = [
        "base_url",
        "bearer_token",
        "client_certificate_file",
        "client_private_key_file",
        "expected_statuses",
        "mode",
        "server_ca_file",
    ]
    .into_iter()
    .collect::<BTreeSet<_>>();
    if actual != expected {
        return Err(ClientError::InvalidRequest(
            "live scenario is invalid".into(),
        ));
    }
    let statuses = object
        .get("expected_statuses")
        .and_then(Value::as_array)
        .filter(|values| values.len() <= 16)
        .ok_or_else(|| ClientError::InvalidRequest("live scenario is invalid".into()))?;
    let expected_statuses = statuses
        .iter()
        .map(|value| {
            value
                .as_str()
                .filter(|value| !value.is_empty())
                .map(ToOwned::to_owned)
                .ok_or_else(|| ClientError::InvalidRequest("live scenario is invalid".into()))
        })
        .collect::<Result<_, _>>()?;
    Ok(Scenario {
        base_url: required_string(object, "base_url")?,
        bearer_token: required_string(object, "bearer_token")?,
        client_certificate_file: required_string(object, "client_certificate_file")?,
        client_private_key_file: required_string(object, "client_private_key_file")?,
        expected_statuses,
        mode: required_string(object, "mode")?,
        server_ca_file: required_string(object, "server_ca_file")?,
    })
}

fn required_string(object: &Map<String, Value>, name: &str) -> Result<String, ClientError> {
    object
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| ClientError::InvalidRequest("live scenario is invalid".into()))
}

fn query() -> Value {
    json!({
        "cypher": "MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 4",
        "deadline_ms": 30000
    })
}

fn stream_options() -> GrpcStreamOptions {
    GrpcStreamOptions::default()
        .purpose("research")
        .workspace("space-a")
        .page_rows(1)
        .execution(GrpcQueryExecution::Auto)
}

async fn positive(config: ClientConfig) -> Result<(), ClientError> {
    let client = GrpcQueryClient::connect(config, GrpcClientOptions::default()).await?;
    let stream = client.stream_pages(&query(), stream_options()).await?;
    require_ids(read_ids(stream).await?)?;
    client.close().await
}

async fn cancel(config: ClientConfig) -> Result<(), ClientError> {
    let client = GrpcQueryClient::connect(
        config,
        GrpcClientOptions::default().with_max_concurrent_streams(1),
    )
    .await?;
    let mut first = client.stream_pages(&query(), stream_options()).await?;
    let page = first
        .next_page()
        .await?
        .ok_or_else(|| ClientError::Protocol("cancellation omitted first page".into()))?;
    if page_ids(&page)? != ["resource-a"] {
        return Err(ClientError::Protocol(
            "cancellation returned an unexpected first page".into(),
        ));
    }
    match client.stream_pages(&query(), stream_options()).await {
        Err(ClientError::InvalidRequest(_)) => {}
        Ok(mut stream) => {
            stream.close().await?;
            return Err(ClientError::Protocol(
                "active stream did not retain its slot".into(),
            ));
        }
        Err(error) => return Err(error),
    }
    first.close().await?;
    let replacement = open_after_release(&client).await?;
    require_ids(read_ids(replacement).await?)?;

    let mut unused = client.stream_pages(&query(), stream_options()).await?;
    unused.close().await?;
    let replacement = open_after_release(&client).await?;
    require_ids(read_ids(replacement).await?)?;
    client.close().await
}

async fn reject(config: ClientConfig, expected: &BTreeSet<String>) -> Result<(), ClientError> {
    if expected.is_empty() {
        return Err(ClientError::InvalidRequest(
            "expected statuses are empty".into(),
        ));
    }
    let client = match GrpcQueryClient::connect(config, GrpcClientOptions::default()).await {
        Ok(client) => client,
        Err(error) if accepts(expected, &error) => return Ok(()),
        Err(error) => return Err(error),
    };
    let mut stream = match client.stream_pages(&query(), stream_options()).await {
        Ok(stream) => stream,
        Err(error) if accepts(expected, &error) => {
            client.close().await?;
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let mut pages = 0usize;
    loop {
        match stream.next_page().await {
            Ok(Some(_)) => pages += 1,
            Ok(None) => {
                return Err(ClientError::Protocol(
                    "rejected stream completed without an error".into(),
                ));
            }
            Err(error) if pages == 0 && accepts(expected, &error) => {
                let _ = stream.close().await;
                client.close().await?;
                return Ok(());
            }
            Err(error) => return Err(error),
        }
    }
}

async fn open_after_release(
    client: &GrpcQueryClient,
) -> Result<cognivium_client::GrpcPageStream, ClientError> {
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match client.stream_pages(&query(), stream_options()).await {
            Ok(stream) => return Ok(stream),
            Err(ClientError::InvalidRequest(_)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn read_ids(
    mut stream: cognivium_client::GrpcPageStream,
) -> Result<Vec<String>, ClientError> {
    let mut output = Vec::new();
    while let Some(page) = stream.next_page().await? {
        output.extend(page_ids(&page)?);
    }
    stream.close().await?;
    Ok(output)
}

fn page_ids(page: &GrpcQueryPage) -> Result<Vec<String>, ClientError> {
    page.rows()
        .iter()
        .map(|row| {
            row.as_object()
                .and_then(|row| row.get("id"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
                .ok_or_else(|| ClientError::Protocol("query row ID is invalid".into()))
        })
        .collect()
}

fn require_ids(mut values: Vec<String>) -> Result<(), ClientError> {
    values.sort();
    if values == ["resource-a", "resource-b", "resource-c"] {
        Ok(())
    } else {
        Err(ClientError::Protocol(
            "consumer returned unexpected rows".into(),
        ))
    }
}

fn accepts(expected: &BTreeSet<String>, error: &ClientError) -> bool {
    match error {
        ClientError::GrpcServer(error) => expected.contains(status_name(error.status())),
        ClientError::Transport { .. } => expected.contains("TRANSPORT_UNAVAILABLE"),
        _ => false,
    }
}

const fn status_name(status: GrpcStatus) -> &'static str {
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

fn classify(error: &ClientError) -> &'static str {
    match error {
        ClientError::Configuration(_) => "Configuration",
        ClientError::InvalidRequest(_) => "InvalidRequest",
        ClientError::Cancelled => "Cancelled",
        ClientError::DeadlineExceeded => "DeadlineExceeded",
        ClientError::Transport { .. } => "Transport",
        ClientError::ResponseTooLarge { .. } => "ResponseTooLarge",
        ClientError::RequestTooLarge { .. } => "RequestTooLarge",
        ClientError::Protocol(_) => "Protocol",
        ClientError::Server(_) => "HttpServer",
        ClientError::GrpcServer(_) => "GrpcServer",
        ClientError::Json(_) => "Json",
    }
}
