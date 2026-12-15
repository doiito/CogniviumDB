use std::io::{self, Read};

use clap::Parser;
use cognivium_client::Client;
use cognivium_mcp::{
    CapabilityCatalog, Cli, CogniviumAdapter, CogniviumMcpServer, McpConfig, StrictJsonLineReader,
    approval::{ApprovalReference, MAX_APPROVAL_REQUEST_BYTES, digest_request_json},
};
use rmcp::{ServiceExt, transport::stdio};
use tracing_subscriber::EnvFilter;

#[cfg(all(feature = "musl-mimalloc", target_env = "musl"))]
#[global_allocator]
static PROCESS_ALLOCATOR: cognivium_process_allocator::MiMalloc =
    cognivium_process_allocator::MiMalloc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if cognivium_process_allocator::emit_build_info_if_requested() {
        return Ok(());
    }
    let cli = Cli::parse();
    if cli.generate_approval_reference {
        println!("{}", ApprovalReference::generate()?.expose());
        return Ok(());
    }
    if cli.digest_approval_request {
        let limit = u64::try_from(MAX_APPROVAL_REQUEST_BYTES)?.saturating_add(1);
        let mut input = Vec::new();
        io::stdin().lock().take(limit).read_to_end(&mut input)?;
        if input.len() > MAX_APPROVAL_REQUEST_BYTES {
            return Err("approval request exceeds its byte boundary".into());
        }
        let digest = digest_request_json(&input).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "approval request JSON is invalid or ambiguous",
            )
        })?;
        println!("{}", digest.encode());
        return Ok(());
    }
    if cli.list_capabilities {
        let enabled_tools = McpConfig::enabled_tools_from_cli(&cli)?;
        let catalog = CapabilityCatalog::new(&enabled_tools);
        println!("{}", serde_json::to_string_pretty(&catalog.snapshot())?);
        return Ok(());
    }
    let config = McpConfig::from_cli(&cli)?;
    if cli.check_config {
        let _client = Client::new(config.client.clone())?;
        println!("configuration valid");
        return Ok(());
    }

    init_stderr_logging()?;
    let client = Client::new(config.client.clone())?;
    let server = CogniviumMcpServer::new(CogniviumAdapter::new(client), &config);
    let connection = server.connection_lifetime();
    let (stdin, stdout) = stdio();
    server
        .serve((
            StrictJsonLineReader::new(
                stdin,
                config.max_message_bytes,
                config.max_json_depth,
                config.max_json_nodes,
                connection,
            ),
            stdout,
        ))
        .await?
        .waiting()
        .await?;
    Ok(())
}

fn init_stderr_logging() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .try_init()?;
    Ok(())
}
