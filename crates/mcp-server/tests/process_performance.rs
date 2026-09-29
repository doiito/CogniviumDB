use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use cognivium_testkit::benchmark::{command as environment_command, report_from_env, write_report};
use serde::Serialize;
use serde_json::{Value, json};

const DEFAULT_SAMPLES: usize = 30;
const DEFAULT_STATIC_REQUESTS: usize = 2_048;
const DEFAULT_SATURATED_REQUESTS: usize = 4_096;
const DEFAULT_PADDING_BYTES: usize = 4_096;
const DEFAULT_MAX_CONCURRENT: usize = 8;
const DEFAULT_RSS_GROWTH_LIMIT_BYTES: u64 = 256 * 1024 * 1024;
const DEFAULT_SAMPLE_TIMEOUT_SECONDS: u64 = 30;
const ORACLE_DELAY: Duration = Duration::from_millis(40);
const TOKEN: &str = "mcp-process-performance-secret";

#[derive(Debug, Clone, Copy, Serialize)]
struct Shape {
    samples: usize,
    static_requests: usize,
    saturated_requests: usize,
    padding_bytes: usize,
    max_concurrent: usize,
    rss_growth_limit_bytes: u64,
    sample_timeout_seconds: u64,
    certify: bool,
}

impl Shape {
    fn from_env() -> Self {
        let shape = Self {
            samples: positive_env("COGNIVIUM_MCP_PROCESS_SAMPLES", DEFAULT_SAMPLES),
            static_requests: positive_env(
                "COGNIVIUM_MCP_PROCESS_STATIC_REQUESTS",
                DEFAULT_STATIC_REQUESTS,
            ),
            saturated_requests: positive_env(
                "COGNIVIUM_MCP_PROCESS_SATURATED_REQUESTS",
                DEFAULT_SATURATED_REQUESTS,
            ),
            padding_bytes: positive_env(
                "COGNIVIUM_MCP_PROCESS_PADDING_BYTES",
                DEFAULT_PADDING_BYTES,
            ),
            max_concurrent: positive_env(
                "COGNIVIUM_MCP_PROCESS_MAX_CONCURRENT",
                DEFAULT_MAX_CONCURRENT,
            ),
            rss_growth_limit_bytes: positive_u64_env(
                "COGNIVIUM_MCP_PROCESS_RSS_LIMIT_BYTES",
                DEFAULT_RSS_GROWTH_LIMIT_BYTES,
            ),
            sample_timeout_seconds: positive_u64_env(
                "COGNIVIUM_MCP_PROCESS_TIMEOUT_SECONDS",
                DEFAULT_SAMPLE_TIMEOUT_SECONDS,
            ),
            certify: std::env::var("COGNIVIUM_MCP_PROCESS_CERTIFY").as_deref() == Ok("1"),
        };
        assert!(shape.max_concurrent <= 1_024);
        assert!(shape.padding_bytes <= 32 * 1024);
        if shape.certify {
            assert!(shape.samples >= DEFAULT_SAMPLES);
            assert!(shape.static_requests >= DEFAULT_STATIC_REQUESTS);
            assert!(shape.saturated_requests >= DEFAULT_SATURATED_REQUESTS);
            assert!(shape.padding_bytes >= DEFAULT_PADDING_BYTES);
            assert!(shape.max_concurrent >= DEFAULT_MAX_CONCURRENT);
        }
        shape
    }

    fn complete_curve(self) -> bool {
        self.samples >= DEFAULT_SAMPLES
            && self.static_requests >= DEFAULT_STATIC_REQUESTS
            && self.saturated_requests >= DEFAULT_SATURATED_REQUESTS
            && self.padding_bytes >= DEFAULT_PADDING_BYTES
            && self.max_concurrent >= DEFAULT_MAX_CONCURRENT
    }

    fn timeout(self) -> Duration {
        Duration::from_secs(self.sample_timeout_seconds)
    }
}

#[derive(Debug, Clone, Copy)]
enum WorkloadKind {
    StaticDiscover,
    SaturatedQuery,
}

impl WorkloadKind {
    const fn label(self) -> &'static str {
        match self {
            Self::StaticDiscover => "static-discover",
            Self::SaturatedQuery => "saturated-query",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
struct ProcessIo {
    read_bytes: u64,
    write_bytes: u64,
    read_calls: u64,
    write_calls: u64,
}

impl ProcessIo {
    fn delta(self, before: Self) -> Self {
        Self {
            read_bytes: self.read_bytes.saturating_sub(before.read_bytes),
            write_bytes: self.write_bytes.saturating_sub(before.write_bytes),
            read_calls: self.read_calls.saturating_sub(before.read_calls),
            write_calls: self.write_calls.saturating_sub(before.write_calls),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ProcessSnapshot {
    minor_faults: u64,
    major_faults: u64,
    user_ticks: u64,
    system_ticks: u64,
    vm_rss_kib: u64,
    vm_hwm_kib: u64,
    io: ProcessIo,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
struct ResponseCounts {
    success: usize,
    busy: usize,
}

#[derive(Debug, Serialize)]
struct Sample {
    ordinal: usize,
    wall_ns: u64,
    requests_per_second_milli: u64,
    input_bytes: u64,
    output_bytes: u64,
    audit_bytes: u64,
    idle_rss_bytes: u64,
    idle_hwm_bytes: u64,
    peak_rss_bytes: u64,
    peak_hwm_bytes: u64,
    hwm_growth_bytes: u64,
    minor_faults: u64,
    major_faults: u64,
    user_ticks: u64,
    system_ticks: u64,
    process_io: ProcessIo,
    responses: ResponseCounts,
    oracle_calls: usize,
    oracle_peak: usize,
}

#[derive(Debug, Serialize)]
struct Summary {
    samples: Vec<u64>,
    minimum: u64,
    p50: u64,
    p95: u64,
    p99: u64,
    maximum: u64,
}

#[derive(Debug, Serialize)]
struct WorkloadReport {
    requests_per_process: usize,
    input_bytes_per_process: usize,
    samples: Vec<Sample>,
    wall_ns: Summary,
    requests_per_second_milli: Summary,
    peak_hwm_bytes: Summary,
    hwm_growth_bytes: Summary,
}

#[derive(Debug, Clone, Copy)]
struct OracleSnapshot {
    calls: usize,
    active: usize,
    peak: usize,
    failures: usize,
}

#[derive(Debug)]
struct OracleMetrics {
    calls: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
    failures: AtomicUsize,
}

impl OracleMetrics {
    fn snapshot(&self) -> OracleSnapshot {
        OracleSnapshot {
            calls: self.calls.load(Ordering::SeqCst),
            active: self.active.load(Ordering::SeqCst),
            peak: self.peak.load(Ordering::SeqCst),
            failures: self.failures.load(Ordering::SeqCst),
        }
    }
}

#[derive(Debug)]
struct ActiveRequest {
    metrics: Arc<OracleMetrics>,
}

impl Drop for ActiveRequest {
    fn drop(&mut self) {
        self.metrics.active.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct HttpOracle {
    address: SocketAddr,
    metrics: Arc<OracleMetrics>,
    stopping: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl HttpOracle {
    fn start(delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let metrics = Arc::new(OracleMetrics {
            calls: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            failures: AtomicUsize::new(0),
        });
        let stopping = Arc::new(AtomicBool::new(false));
        let worker_metrics = Arc::clone(&metrics);
        let worker_stopping = Arc::clone(&stopping);
        let thread = thread::spawn(move || {
            let mut handlers = Vec::new();
            while !worker_stopping.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        if worker_stopping.load(Ordering::SeqCst) {
                            break;
                        }
                        let metrics = Arc::clone(&worker_metrics);
                        handlers.push(thread::spawn(move || {
                            if handle_oracle_request(stream, delay, Arc::clone(&metrics)).is_err() {
                                metrics.failures.fetch_add(1, Ordering::SeqCst);
                            }
                        }));
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(_) => {
                        worker_metrics.failures.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                }
            }
            for handler in handlers {
                if handler.join().is_err() {
                    worker_metrics.failures.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        Self {
            address,
            metrics,
            stopping,
            thread: Some(thread),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.address)
    }

    fn begin_sample(&self) -> OracleSnapshot {
        let snapshot = self.metrics.snapshot();
        assert_eq!(snapshot.active, 0);
        self.metrics.peak.store(0, Ordering::SeqCst);
        OracleSnapshot {
            peak: 0,
            ..snapshot
        }
    }

    fn end_sample(&self, before: OracleSnapshot) -> OracleSnapshot {
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.metrics.active.load(Ordering::SeqCst) != 0 {
            assert!(Instant::now() < deadline, "oracle requests did not drain");
            thread::sleep(Duration::from_millis(1));
        }
        let after = self.metrics.snapshot();
        assert_eq!(after.active, 0);
        assert_eq!(after.failures, before.failures);
        OracleSnapshot {
            calls: after.calls.saturating_sub(before.calls),
            active: 0,
            peak: after.peak,
            failures: 0,
        }
    }

    fn stop(mut self) {
        self.stopping.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.address);
        self.thread.take().unwrap().join().unwrap();
        let snapshot = self.metrics.snapshot();
        assert_eq!(snapshot.active, 0);
        assert_eq!(snapshot.failures, 0);
    }
}

fn handle_oracle_request(
    stream: TcpStream,
    delay: Duration,
    metrics: Arc<OracleMetrics>,
) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 || !line.starts_with("POST /v1/query ") {
        return Err(io::Error::other("unexpected oracle request line"));
    }
    let mut content_length = None;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "oracle request headers were truncated",
            ));
        }
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = Some(value.trim().parse::<usize>().map_err(io::Error::other)?);
        }
    }
    let mut body = vec![0u8; content_length.unwrap_or(0)];
    reader.read_exact(&mut body)?;
    serde_json::from_slice::<Value>(&body).map_err(io::Error::other)?;

    metrics.calls.fetch_add(1, Ordering::SeqCst);
    let active = metrics.active.fetch_add(1, Ordering::SeqCst) + 1;
    metrics.peak.fetch_max(active, Ordering::SeqCst);
    let _active = ActiveRequest {
        metrics: Arc::clone(&metrics),
    };
    thread::sleep(delay);

    let response_body = b"{\"ok\":true}";
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nx-cognivium-protocol-version: 1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        response_body.len()
    );
    let mut stream = reader.into_inner();
    stream.write_all(response.as_bytes())?;
    stream.write_all(response_body)?;
    stream.flush()
}

#[test]
#[ignore = "production process/RSS characterization requires an explicit persistent report path"]
fn production_process_rss_and_stdio_throughput_gate() {
    if !cfg!(target_os = "linux") {
        panic!("MCP process performance gate requires Linux /proc");
    }
    if cfg!(debug_assertions) {
        panic!("MCP process performance gate requires --profile production");
    }
    let shape = Shape::from_env();
    let root = prepare_root();
    let (source_commit, source_dirty) = source_state();
    if shape.certify {
        assert!(!source_dirty, "certification requires a clean source tree");
        assert!(shape.complete_curve());
    }

    let static_frames = Arc::<[u8]>::from(static_frames(shape.static_requests));
    let saturated_frames = Arc::<[u8]>::from(saturated_frames(
        shape.saturated_requests,
        shape.padding_bytes,
    ));
    let oracle = HttpOracle::start(ORACLE_DELAY);
    let base_url = oracle.base_url();

    let mut static_samples = Vec::with_capacity(shape.samples);
    let mut saturated_samples = Vec::with_capacity(shape.samples);
    for ordinal in 0..shape.samples {
        static_samples.push(run_sample(
            &root,
            ordinal,
            WorkloadKind::StaticDiscover,
            Arc::clone(&static_frames),
            shape.static_requests,
            &base_url,
            shape,
            None,
        ));
        let before = oracle.begin_sample();
        let sample = run_sample(
            &root,
            ordinal,
            WorkloadKind::SaturatedQuery,
            Arc::clone(&saturated_frames),
            shape.saturated_requests,
            &base_url,
            shape,
            Some((&oracle, before)),
        );
        assert_eq!(sample.oracle_calls, sample.responses.success);
        assert!(sample.responses.success > 0);
        assert!(sample.responses.busy > 0);
        assert!(sample.oracle_peak <= shape.max_concurrent);
        saturated_samples.push(sample);
    }
    oracle.stop();
    fs::remove_dir(&root).unwrap();

    let static_report = workload_report(shape.static_requests, static_frames.len(), static_samples);
    let saturated_report = workload_report(
        shape.saturated_requests,
        saturated_frames.len(),
        saturated_samples,
    );
    let (report_file, mut environment) = report_from_env("COGNIVIUM_MCP_PROCESS_REPORT").unwrap();
    environment["scope"] = json!(
        "Production cognivium-mcp child processes over stdio and a loopback delayed HTTP oracle; no database storage path and no HDD claim"
    );
    environment["host_exclusive"] = json!(false);
    environment["transport"] = json!({"mcp":"stdio pipe","upstream":"loopback HTTP/1.1 oracle"});
    write_report(
        report_file,
        &json!({
            "format_version": 1,
            "source_commit": source_commit,
            "source_dirty": source_dirty,
            "profile": "production",
            "measurement_level": if shape.complete_curve() { "complete_local_curve" } else { "smoke" },
            "shape": shape,
            "environment": environment,
            "gates": {
                "response_id_set_exact": true,
                "secret_absent_from_stderr": true,
                "rss_growth_limit_bytes": shape.rss_growth_limit_bytes,
                "upstream_peak_limit": shape.max_concurrent,
            },
            "static_discover": static_report,
            "saturated_query": saturated_report,
            "limitations": [
                "shared host; throughput is characterization rather than an exclusive-host SLA",
                "stdio pipe and loopback HTTP; not remote transport throughput",
                "no CogniviumDB storage I/O and no physical-HDD conclusion",
                "not a long-duration soak, coverage-guided fuzz, or native ARM64 result"
            ]
        }),
    )
    .unwrap();
}

#[allow(clippy::too_many_arguments)]
fn run_sample(
    root: &Path,
    ordinal: usize,
    kind: WorkloadKind,
    frames: Arc<[u8]>,
    requests: usize,
    base_url: &str,
    shape: Shape,
    oracle: Option<(&HttpOracle, OracleSnapshot)>,
) -> Sample {
    let output_path = root.join(format!("{}-{ordinal:02}.stdout", kind.label()));
    let audit_path = root.join(format!("{}-{ordinal:02}.stderr", kind.label()));
    let output = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&output_path)
        .unwrap();
    let audit = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&audit_path)
        .unwrap();
    let max_concurrent = shape.max_concurrent.to_string();
    let mut child = Command::new(env!("CARGO_BIN_EXE_cognivium-mcp"))
        .args([
            "--base-url",
            base_url,
            "--allow-insecure-loopback",
            "--tools",
            "cognivium_query",
            "--request-timeout-ms",
            "10000",
            "--eof-drain-timeout-ms",
            "5000",
            "--max-request-bytes",
            "65536",
            "--max-result-bytes",
            "65536",
            "--max-json-depth",
            "32",
            "--max-json-nodes",
            "256",
            "--max-concurrent-requests",
            max_concurrent.as_str(),
        ])
        .env("COGNIVIUM_API_TOKEN", TOKEN)
        .env("RUST_LOG", "info")
        .stdin(Stdio::piped())
        .stdout(Stdio::from(output))
        .stderr(Stdio::from(audit))
        .spawn()
        .unwrap();
    let pid = child.id();
    let idle = wait_for_idle(pid, &mut child, shape.timeout(), &audit_path);
    let mut latest = idle;
    let mut peak_rss_kib = idle.vm_rss_kib;
    let mut peak_hwm_kib = idle.vm_hwm_kib;
    let stdin = child.stdin.take().unwrap();
    let writer_frames = Arc::clone(&frames);
    let started = Instant::now();
    let writer = thread::spawn(move || -> io::Result<()> {
        let mut writer = BufWriter::new(stdin);
        writer.write_all(&writer_frames)?;
        writer.flush()
    });

    let status = loop {
        if let Ok(snapshot) = process_snapshot(pid) {
            latest = snapshot;
            peak_rss_kib = peak_rss_kib.max(snapshot.vm_rss_kib);
            peak_hwm_kib = peak_hwm_kib.max(snapshot.vm_hwm_kib);
        }
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > shape.timeout() {
            child.kill().unwrap();
            let _ = child.wait();
            panic!(
                "{} sample {ordinal} exceeded {:?}: {}",
                kind.label(),
                shape.timeout(),
                read_lossy(&audit_path)
            );
        }
        thread::sleep(Duration::from_millis(1));
    };
    writer.join().unwrap().unwrap();
    let wall_ns = nanos(started.elapsed());
    assert!(
        status.success(),
        "{} sample {ordinal} failed with {status}: {}",
        kind.label(),
        read_lossy(&audit_path)
    );
    let audit_bytes = fs::metadata(&audit_path).unwrap().len();
    let audit_text = read_lossy(&audit_path);
    assert!(!audit_text.contains(TOKEN));
    let output_bytes = fs::metadata(&output_path).unwrap().len();
    let responses = validate_responses(&output_path, kind, requests);
    let oracle = oracle
        .map(|(oracle, before)| oracle.end_sample(before))
        .unwrap_or(OracleSnapshot {
            calls: 0,
            active: 0,
            peak: 0,
            failures: 0,
        });
    let hwm_growth_bytes = peak_hwm_kib
        .saturating_sub(idle.vm_hwm_kib)
        .saturating_mul(1024);
    assert!(
        hwm_growth_bytes <= shape.rss_growth_limit_bytes,
        "{} sample {ordinal} RSS growth {hwm_growth_bytes} exceeded {}",
        kind.label(),
        shape.rss_growth_limit_bytes
    );
    let sample = Sample {
        ordinal,
        wall_ns,
        requests_per_second_milli: throughput_milli(requests, wall_ns),
        input_bytes: frames.len() as u64,
        output_bytes,
        audit_bytes,
        idle_rss_bytes: idle.vm_rss_kib.saturating_mul(1024),
        idle_hwm_bytes: idle.vm_hwm_kib.saturating_mul(1024),
        peak_rss_bytes: peak_rss_kib.saturating_mul(1024),
        peak_hwm_bytes: peak_hwm_kib.saturating_mul(1024),
        hwm_growth_bytes,
        minor_faults: latest.minor_faults.saturating_sub(idle.minor_faults),
        major_faults: latest.major_faults.saturating_sub(idle.major_faults),
        user_ticks: latest.user_ticks.saturating_sub(idle.user_ticks),
        system_ticks: latest.system_ticks.saturating_sub(idle.system_ticks),
        process_io: latest.io.delta(idle.io),
        responses,
        oracle_calls: oracle.calls,
        oracle_peak: oracle.peak,
    };
    fs::remove_file(output_path).unwrap();
    fs::remove_file(audit_path).unwrap();
    sample
}

fn wait_for_idle(
    pid: u32,
    child: &mut std::process::Child,
    timeout: Duration,
    audit_path: &Path,
) -> ProcessSnapshot {
    let started = Instant::now();
    let mut latest = None;
    let mut observations = 0usize;
    while observations < 20 {
        if let Some(status) = child.try_wait().unwrap() {
            panic!(
                "MCP process exited before workload with {status}: {}",
                read_lossy(audit_path)
            );
        }
        if let Ok(snapshot) = process_snapshot(pid) {
            latest = Some(snapshot);
            observations += 1;
        }
        assert!(started.elapsed() <= timeout, "MCP idle sampling timed out");
        thread::sleep(Duration::from_millis(5));
    }
    latest.expect("MCP process status was never observable")
}

fn validate_responses(path: &Path, kind: WorkloadKind, requests: usize) -> ResponseCounts {
    let mut seen = vec![false; requests];
    let mut counts = ResponseCounts::default();
    let reader = BufReader::new(fs::File::open(path).unwrap());
    for line in reader.lines() {
        let value: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let id = value["id"].as_u64().expect("response ID must be u64") as usize;
        assert!((1..=requests).contains(&id));
        assert!(!std::mem::replace(&mut seen[id - 1], true));
        match kind {
            WorkloadKind::StaticDiscover => {
                assert_eq!(value["result"]["supportedVersions"][0], "2026-07-28");
                counts.success += 1;
            }
            WorkloadKind::SaturatedQuery => {
                if value["result"]["isError"] == false {
                    counts.success += 1;
                } else {
                    assert_eq!(
                        value["result"]["structuredContent"]["error"]["code"],
                        "SERVER_BUSY"
                    );
                    assert_eq!(
                        value["result"]["structuredContent"]["error"]["retryable"],
                        true
                    );
                    counts.busy += 1;
                }
            }
        }
    }
    assert!(seen.into_iter().all(|present| present));
    assert_eq!(counts.success + counts.busy, requests);
    counts
}

fn process_snapshot(pid: u32) -> io::Result<ProcessSnapshot> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let fields = stat
        .rsplit_once(')')
        .ok_or_else(|| io::Error::other("process stat omitted comm terminator"))?
        .1
        .split_whitespace()
        .collect::<Vec<_>>();
    let field = |index: usize| -> io::Result<u64> {
        fields
            .get(index)
            .ok_or_else(|| io::Error::other("process stat field is missing"))?
            .parse()
            .map_err(io::Error::other)
    };
    let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
    let io = fs::read_to_string(format!("/proc/{pid}/io"))?;
    Ok(ProcessSnapshot {
        minor_faults: field(7)?,
        major_faults: field(9)?,
        user_ticks: field(11)?,
        system_ticks: field(12)?,
        vm_rss_kib: named_u64(&status, "VmRSS:")?,
        vm_hwm_kib: named_u64(&status, "VmHWM:")?,
        io: ProcessIo {
            read_bytes: named_u64(&io, "read_bytes:")?,
            write_bytes: named_u64(&io, "write_bytes:")?,
            read_calls: named_u64(&io, "syscr:")?,
            write_calls: named_u64(&io, "syscw:")?,
        },
    })
}

fn named_u64(text: &str, name: &str) -> io::Result<u64> {
    text.lines()
        .find_map(|line| {
            line.strip_prefix(name)?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
        .ok_or_else(|| io::Error::other(format!("process field {name} is missing")))
}

fn static_frames(requests: usize) -> Vec<u8> {
    let mut output = Vec::new();
    for id in 1..=requests {
        serde_json::to_writer(
            &mut output,
            &json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "server/discover",
                "params": {"_meta": metadata()}
            }),
        )
        .unwrap();
        output.push(b'\n');
    }
    output
}

fn saturated_frames(requests: usize, padding_bytes: usize) -> Vec<u8> {
    let padding = "x".repeat(padding_bytes);
    let mut output = Vec::new();
    for id in 1..=requests {
        serde_json::to_writer(
            &mut output,
            &json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "_meta": metadata(),
                    "name": "cognivium_query",
                    "arguments": {"request": {"cypher": "RETURN 1", "padding": padding}}
                }
            }),
        )
        .unwrap();
        output.push(b'\n');
    }
    output
}

fn metadata() -> Value {
    json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {
            "name": "cognivium-process-performance",
            "version": "1.0.0"
        }
    })
}

fn workload_report(requests: usize, input_bytes: usize, samples: Vec<Sample>) -> WorkloadReport {
    WorkloadReport {
        requests_per_process: requests,
        input_bytes_per_process: input_bytes,
        wall_ns: summary(samples.iter().map(|sample| sample.wall_ns)),
        requests_per_second_milli: summary(
            samples
                .iter()
                .map(|sample| sample.requests_per_second_milli),
        ),
        peak_hwm_bytes: summary(samples.iter().map(|sample| sample.peak_hwm_bytes)),
        hwm_growth_bytes: summary(samples.iter().map(|sample| sample.hwm_growth_bytes)),
        samples,
    }
}

fn summary(values: impl Iterator<Item = u64>) -> Summary {
    let samples = values.collect::<Vec<_>>();
    assert!(!samples.is_empty());
    let mut sorted = samples.clone();
    sorted.sort_unstable();
    let percentile = |percent: usize| sorted[(sorted.len() * percent).div_ceil(100) - 1];
    Summary {
        minimum: sorted[0],
        p50: percentile(50),
        p95: percentile(95),
        p99: percentile(99),
        maximum: *sorted.last().unwrap(),
        samples,
    }
}

fn prepare_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("COGNIVIUM_MCP_PROCESS_ROOT")
            .expect("COGNIVIUM_MCP_PROCESS_ROOT is required"),
    );
    assert!(
        root.is_absolute(),
        "process performance root must be absolute"
    );
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    assert!(!root.exists(), "process performance root must not exist");
    let parent = root.parent().unwrap().canonicalize().unwrap();
    let filesystem =
        environment_command("stat", &["-f", "--format=%T", parent.to_str().unwrap()]).unwrap();
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
    fs::create_dir(&root).unwrap();
    root
}

fn source_state() -> (String, bool) {
    let commit = environment_command("git", &["rev-parse", "HEAD"]).unwrap();
    let dirty = environment_command("git", &["status", "--porcelain"])
        .unwrap()
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    (commit, dirty)
}

fn positive_env(name: &str, default: usize) -> usize {
    let value = std::env::var(name)
        .ok()
        .map(|value| value.parse().expect("performance shape must be usize"))
        .unwrap_or(default);
    assert!(value > 0, "{name} must be positive");
    value
}

fn positive_u64_env(name: &str, default: u64) -> u64 {
    let value = std::env::var(name)
        .ok()
        .map(|value| value.parse().expect("performance shape must be u64"))
        .unwrap_or(default);
    assert!(value > 0, "{name} must be positive");
    value
}

fn throughput_milli(requests: usize, elapsed_ns: u64) -> u64 {
    u64::try_from((requests as u128 * 1_000_000_000_000_u128) / u128::from(elapsed_ns)).unwrap()
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap()
}

fn read_lossy(path: &Path) -> String {
    String::from_utf8_lossy(&fs::read(path).unwrap_or_default()).into_owned()
}
