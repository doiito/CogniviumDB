use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::{Daemon, bounded_file};

#[derive(Debug)]
pub struct ProbeResult {
    pub status: u16,
    pub body: Value,
    pub latency_ns: u64,
}

pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(1))
        .timeout(Duration::from_secs(3))
        .no_proxy()
        .build()
        .expect("build loopback probe client")
}

pub async fn request(client: &reqwest::Client, address: SocketAddr, token: &str) -> ProbeResult {
    let started = Instant::now();
    match client
        .get(format!("http://{address}/metrics"))
        .bearer_auth(token)
        .send()
        .await
    {
        Ok(response) => {
            let status = response.status().as_u16();
            let body = response.json().await.unwrap_or(Value::Null);
            ProbeResult {
                status,
                body,
                latency_ns: nanos(started.elapsed()),
            }
        }
        Err(_) => ProbeResult {
            status: 0,
            body: Value::Null,
            latency_ns: nanos(started.elapsed()),
        },
    }
}

pub async fn health(client: &reqwest::Client, address: SocketAddr, endpoint: &str) -> ProbeResult {
    assert!(matches!(endpoint, "live" | "ready"));
    let started = Instant::now();
    match client
        .get(format!("http://{address}/health/{endpoint}"))
        .send()
        .await
    {
        Ok(response) => ProbeResult {
            status: response.status().as_u16(),
            body: Value::Null,
            latency_ns: nanos(started.elapsed()),
        },
        Err(_) => ProbeResult {
            status: 0,
            body: Value::Null,
            latency_ns: nanos(started.elapsed()),
        },
    }
}

pub async fn wait_status(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    token: &str,
    expected: u16,
    timeout: Duration,
) -> Value {
    try_wait_status(daemon, client, token, expected, timeout)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

pub async fn try_wait_status(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    token: &str,
    expected: u16,
    timeout: Duration,
) -> Result<Value, String> {
    let deadline = Instant::now() + timeout;
    loop {
        daemon.wait_for_exit_check().await;
        let result = request(client, daemon.address(), token).await;
        if result.status == expected {
            return Ok(result.body);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "expected {expected}, got {}; log: {}",
                result.status,
                bounded_file(daemon.log_path())
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn wait_generation(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    token: &str,
    generation: u64,
    timeout: Duration,
) -> Value {
    try_wait_generation(daemon, client, token, generation, timeout)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

pub async fn try_wait_generation(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    token: &str,
    generation: u64,
    timeout: Duration,
) -> Result<Value, String> {
    let deadline = Instant::now() + timeout;
    loop {
        let body = try_wait_status(
            daemon,
            client,
            token,
            200,
            deadline.saturating_duration_since(Instant::now()),
        )
        .await?;
        if body["authorization"]["configurationGeneration"] == generation {
            return Ok(body);
        }
        if Instant::now() >= deadline {
            return Err("authorization generation timeout".to_owned());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
