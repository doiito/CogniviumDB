use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use cognivium_audit_archive::{ArchiveStore, ExportLimits, export_once};
use cognivium_client::{Client, ClientConfig};
use cognivium_private_file::read_private_token;

#[derive(Parser)]
#[command(about = "Export bounded Query audit pages to an independent local archive")]
struct Args {
    #[arg(long)]
    base_url: String,
    #[arg(long)]
    bearer_file: PathBuf,
    #[arg(long)]
    source: String,
    #[arg(long)]
    tenant: String,
    #[arg(long)]
    archive_dir: PathBuf,
    #[arg(long, default_value_t = 16)]
    max_pages: usize,
    #[arg(long, default_value_t = 128)]
    max_rows: usize,
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    max_materialized_bytes: usize,
    #[arg(long, default_value_t = 15_000)]
    deadline_ms: u64,
    #[arg(long)]
    server_ca_file: Option<PathBuf>,
    #[arg(long)]
    client_certificate_file: Option<PathBuf>,
    #[arg(long)]
    client_private_key_file: Option<PathBuf>,
    #[arg(long)]
    server_name: Option<String>,
    #[arg(long, help = "Only permits plain HTTP to a loopback address")]
    allow_insecure_loopback: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let token = read_private_token(&args.bearer_file, "audit Bearer token")?;
    let mut builder = ClientConfig::builder(args.base_url, token)
        .request_timeout(Duration::from_millis(
            args.deadline_ms.saturating_add(5_000),
        ))
        .allow_insecure_loopback(args.allow_insecure_loopback);
    if let Some(path) = args.server_ca_file {
        builder = builder.server_ca_file(path);
    }
    if let Some(path) = args.client_certificate_file {
        builder = builder.client_certificate_file(path);
    }
    if let Some(path) = args.client_private_key_file {
        builder = builder.client_private_key_file(path);
    }
    if let Some(name) = args.server_name {
        builder = builder.server_name(name);
    }
    let client = Client::new(builder.build()?)?;
    let mut store = ArchiveStore::open(args.archive_dir, &args.source, &args.tenant)?;
    let report = export_once(
        &client,
        &mut store,
        ExportLimits {
            max_pages: args.max_pages,
            max_rows: args.max_rows,
            max_materialized_bytes: args.max_materialized_bytes,
            deadline_ms: args.deadline_ms,
        },
    )
    .await?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}
