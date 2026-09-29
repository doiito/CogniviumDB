use std::io;

use clap::Parser;
use cognivium_client::Client;
use cognivium_mcp::{
    BoundedLineReader, CapabilityCatalog, Cli, CogniviumAdapter, CogniviumMcpServer, McpConfig,
};
use rmcp::{ServiceExt, transport::stdio};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let cli = Cli::parse();
    if cli.list_capabilities {
        let enabled_tools = McpConfig::enabled_tools_from_cli(&cli)?;
        let catalog = CapabilityCatalog::new(&enabled_tools);
        println!("{}", serde_json::to_string_pretty(&catalog.snapshot())?);
        return Ok(());
    }
    let config = McpConfig::from_cli(&cli)?;
    if cli.check_config {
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
            BoundedLineReader::new(stdin, config.max_message_bytes, connection),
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
