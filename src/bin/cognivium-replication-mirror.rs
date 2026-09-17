use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use cognivium_replication_http::ReplicationHttpConfig;
use cognivium_replication_local::LocalReplicationConfig;
use cognivium_replication_mirror::{
    MirrorConfig, MirrorError, MirrorLimits, MirrorSession, MirrorSyncReceipt,
};
use serde::Serialize;

const MIN_DEADLINE_SECONDS: u64 = 60;
const MAX_DEADLINE_SECONDS: u64 = 24 * 60 * 60;
const MAX_TOKEN_FILE_BYTES: u64 = 16 * 1024 + 2;

#[derive(Debug, Parser)]
#[command(
    about = "Mirror a fenced CogniviumDB replication source into a durable local package spool",
    version
)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run one bounded synchronization cycle.
    Sync(MirrorArguments),
    /// Poll continuously with bounded retry backoff until terminated.
    Run(RunArguments),
}

#[derive(Debug, Args)]
struct RunArguments {
    #[command(flatten)]
    mirror: MirrorArguments,
    #[arg(long, default_value_t = 5)]
    poll_interval_seconds: u64,
    #[arg(long, default_value_t = 1)]
    retry_initial_seconds: u64,
    #[arg(long, default_value_t = 60)]
    retry_maximum_seconds: u64,
}

#[derive(Debug, Args)]
struct MirrorArguments {
    #[arg(long)]
    source_url: String,
    #[arg(long)]
    token_file: PathBuf,
    #[arg(long)]
    spool: PathBuf,
    #[arg(long)]
    bootstrap_head: u64,
    #[arg(long, default_value_t = false)]
    allow_insecure_loopback: bool,
    #[arg(long, default_value_t = 5)]
    connect_timeout_seconds: u64,
    #[arg(long, default_value_t = 30)]
    request_timeout_seconds: u64,
    #[arg(long, default_value_t = 6 * 60 * 60)]
    cycle_deadline_seconds: u64,
    #[arg(long, default_value_t = 1_024)]
    maximum_packages: usize,
    #[arg(long, default_value_t = 100_000_000)]
    maximum_records: u64,
    #[arg(long, default_value_t = 1_048_576)]
    maximum_pages: usize,
    #[arg(long, default_value_t = 64 * 1024 * 1024 * 1024)]
    maximum_encoded_bytes: u64,
    #[arg(long, default_value_t = 128 * 1024 * 1024 * 1024)]
    maximum_decoded_bytes: u64,
    #[arg(long, default_value_t = 128 * 1024 * 1024 * 1024)]
    maximum_staging_bytes: u64,
    #[arg(long, default_value_t = 512 * 1024 * 1024)]
    codec_memory_bytes: usize,
    #[arg(long, default_value_t = 1024 * 1024 * 1024)]
    capacity_emergency_reserve_bytes: u64,
}

#[derive(Debug, Serialize)]
struct Envelope<T> {
    schema_version: u16,
    operation: &'static str,
    receipt: T,
}

#[derive(Debug, Serialize)]
struct RetryEvent<'a> {
    schema_version: u16,
    event: &'static str,
    retry_in_seconds: u64,
    error: &'a str,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match Arguments::parse().command {
        Command::Sync(arguments) => sync(arguments).await?,
        Command::Run(arguments) => run(arguments).await?,
    }
    Ok(())
}

async fn sync(arguments: MirrorArguments) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = cycle_deadline(&arguments)?;
    let mut session = open_session(arguments).await?;
    let receipt = tokio::time::timeout(deadline, session.synchronize())
        .await
        .map_err(|_| "replication mirror synchronization exceeded its cycle deadline")??;
    print_receipt(receipt)?;
    Ok(())
}

async fn run(arguments: RunArguments) -> Result<(), Box<dyn std::error::Error>> {
    validate_run(&arguments)?;
    let deadline = cycle_deadline(&arguments.mirror)?;
    let poll = Duration::from_secs(arguments.poll_interval_seconds);
    let retry_initial = arguments.retry_initial_seconds;
    let retry_maximum = arguments.retry_maximum_seconds;
    let mut session = open_session(arguments.mirror).await?;
    let mut retry_seconds = retry_initial;
    loop {
        let result = tokio::select! {
            result = tokio::time::timeout(deadline, session.synchronize()) => Some(result),
            () = shutdown_signal() => None,
        };
        let Some(result) = result else {
            return Ok(());
        };
        match result {
            Ok(Ok(receipt)) => {
                let caught_up = receipt.caught_up;
                print_receipt(receipt)?;
                retry_seconds = retry_initial;
                if caught_up && wait_or_shutdown(poll).await {
                    return Ok(());
                }
            }
            Ok(Err(error)) if error.retryable() => {
                print_retry(retry_seconds, &error.to_string())?;
                if wait_or_shutdown(Duration::from_secs(retry_seconds)).await {
                    return Ok(());
                }
                retry_seconds = retry_seconds.saturating_mul(2).min(retry_maximum);
            }
            Ok(Err(error)) => return Err(error.into()),
            Err(_) => {
                print_retry(retry_seconds, "synchronization cycle deadline exceeded")?;
                if wait_or_shutdown(Duration::from_secs(retry_seconds)).await {
                    return Ok(());
                }
                retry_seconds = retry_seconds.saturating_mul(2).min(retry_maximum);
            }
        }
    }
}

async fn open_session(arguments: MirrorArguments) -> Result<MirrorSession, MirrorError> {
    let spool = existing_directory(&arguments.spool, "spool")
        .map_err(|value| MirrorError::Configuration(value.to_string()))?;
    let token = read_token(&arguments.token_file)
        .map_err(|value| MirrorError::Configuration(value.to_string()))?;
    let http = ReplicationHttpConfig::builder(arguments.source_url, token)
        .connect_timeout(Duration::from_secs(arguments.connect_timeout_seconds))
        .request_timeout(Duration::from_secs(arguments.request_timeout_seconds))
        .allow_insecure_loopback(arguments.allow_insecure_loopback)
        .build()?;
    let mut config = MirrorConfig::new(http, spool, arguments.bootstrap_head);
    config.limits = MirrorLimits {
        maximum_packages: arguments.maximum_packages,
        maximum_records: arguments.maximum_records,
        maximum_pages: arguments.maximum_pages,
        maximum_encoded_bytes: arguments.maximum_encoded_bytes,
        maximum_decoded_bytes: arguments.maximum_decoded_bytes,
    };
    config.local = LocalReplicationConfig {
        max_download_bytes: arguments.maximum_staging_bytes,
        max_codec_memory_bytes: arguments.codec_memory_bytes,
        capacity_emergency_reserve_bytes: arguments.capacity_emergency_reserve_bytes,
        ..LocalReplicationConfig::default()
    };
    MirrorSession::open(config).await
}

fn cycle_deadline(arguments: &MirrorArguments) -> Result<Duration, Box<dyn std::error::Error>> {
    if !(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&arguments.cycle_deadline_seconds) {
        return Err("cycle deadline seconds are outside 60..=86400".into());
    }
    Ok(Duration::from_secs(arguments.cycle_deadline_seconds))
}

fn validate_run(arguments: &RunArguments) -> Result<(), Box<dyn std::error::Error>> {
    if arguments.poll_interval_seconds == 0
        || arguments.poll_interval_seconds > 3_600
        || arguments.retry_initial_seconds == 0
        || arguments.retry_maximum_seconds > 3_600
        || arguments.retry_initial_seconds > arguments.retry_maximum_seconds
    {
        return Err("poll/retry seconds are outside their safe bounds".into());
    }
    Ok(())
}

fn read_token(path: &Path) -> Result<String, Box<dyn std::error::Error>> {
    absolute_utf8(path, "token file")?;
    let named = fs::symlink_metadata(path)?;
    if named.file_type().is_symlink() || !named.is_file() {
        return Err("token file must be an existing non-symlink regular file".into());
    }
    #[cfg(unix)]
    let file = {
        use std::fs::File;
        use std::os::unix::fs::MetadataExt;

        let descriptor = rustix::fs::openat(
            rustix::fs::CWD,
            path,
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::empty(),
        )?;
        let file = File::from(descriptor);
        let opened = file.metadata()?;
        if !opened.is_file() || (opened.dev(), opened.ino()) != (named.dev(), named.ino()) {
            return Err("token file identity changed while opening".into());
        }
        file
    };
    #[cfg(not(unix))]
    let file = fs::File::open(path)?;
    let metadata = file.metadata()?;
    if metadata.len() > MAX_TOKEN_FILE_BYTES {
        return Err("token file exceeds 16 KiB".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.mode() & 0o077 != 0 {
            return Err("token file must not be accessible by group or other users".into());
        }
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_TOKEN_FILE_BYTES {
        return Err("token file exceeds 16 KiB".into());
    }
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
        if bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
    Ok(String::from_utf8(bytes)?)
}

fn absolute_utf8(path: &Path, name: &str) -> Result<(), Box<dyn std::error::Error>> {
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(format!("{name} must be an absolute UTF-8 path").into());
    }
    Ok(())
}

fn existing_directory(path: &Path, name: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    absolute_utf8(path, name)?;
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(format!("{name} must be an existing non-symlink directory").into());
    }
    Ok(fs::canonicalize(path)?)
}

fn print_receipt(receipt: MirrorSyncReceipt) -> Result<(), Box<dyn std::error::Error>> {
    println!(
        "{}",
        serde_json::to_string(&Envelope {
            schema_version: 1,
            operation: "sync",
            receipt,
        })?
    );
    Ok(())
}

fn print_retry(seconds: u64, error: &str) -> Result<(), Box<dyn std::error::Error>> {
    eprintln!(
        "{}",
        serde_json::to_string(&RetryEvent {
            schema_version: 1,
            event: "retry",
            retry_in_seconds: seconds,
            error,
        })?
    );
    Ok(())
}

async fn wait_or_shutdown(duration: Duration) -> bool {
    tokio::select! {
        () = tokio::time::sleep(duration) => false,
        () = shutdown_signal() => true,
    }
}

#[cfg(unix)]
async fn shutdown_signal() {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler must be installable");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = terminate.recv() => {},
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}
