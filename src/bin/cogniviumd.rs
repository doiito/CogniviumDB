use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use cogniviumdb::api::{self, ApiKeys};
use cogniviumdb::{Database, DatabaseConfig};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "cogniviumd",
    version,
    about = "CogniviumDB server and maintenance utility"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Serve {
        #[arg(long, env = "COGNIVIUM_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "COGNIVIUM_LISTEN", default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        #[arg(long, env = "COGNIVIUM_API_KEYS", hide_env_values = true)]
        api_keys: String,
        #[arg(long, env = "COGNIVIUM_MAX_BODY_BYTES", default_value_t = 2 * 1024 * 1024)]
        max_body_bytes: usize,
        #[arg(
            long,
            env = "COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS",
            default_value_t = 1_000
        )]
        index_maintenance_interval_ms: u64,
    },
    Verify {
        #[arg(long)]
        data_dir: PathBuf,
    },
    Backup {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
    Checkpoint {
        #[arg(long)]
        data_dir: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    match Cli::parse().command {
        Command::Serve {
            data_dir,
            listen,
            api_keys,
            max_body_bytes,
            index_maintenance_interval_ms,
        } => {
            let database = Arc::new(Database::open(DatabaseConfig::new(data_dir))?);
            let listener = tokio::net::TcpListener::bind(listen).await?;
            let maintenance = (index_maintenance_interval_ms > 0).then(|| {
                let database = database.clone();
                tokio::spawn(async move {
                    let mut interval = tokio::time::interval(std::time::Duration::from_millis(
                        index_maintenance_interval_ms,
                    ));
                    interval.tick().await;
                    loop {
                        interval.tick().await;
                        let database = database.clone();
                        match tokio::task::spawn_blocking(move || {
                            database.run_index_maintenance("system")
                        })
                        .await
                        {
                            Ok(Ok(report)) if !report.success => {
                                warn!(reason = ?report.reason_code, "index maintenance was deferred");
                            }
                            Ok(Err(error)) => warn!(%error, "index maintenance failed"),
                            Err(error) => warn!(%error, "index maintenance task failed"),
                            Ok(Ok(_)) => {}
                        }
                    }
                })
            });
            info!(address = %listen, "CogniviumDB is ready");
            let result = axum::serve(
                listener,
                api::router(database, ApiKeys::parse(&api_keys)?, max_body_bytes),
            )
            .with_graceful_shutdown(shutdown_signal())
            .await;
            if let Some(maintenance) = maintenance {
                maintenance.abort();
            }
            result?;
        }
        Command::Verify { data_dir } => {
            let database = Database::open(DatabaseConfig::new(data_dir))?;
            println!("{}", serde_json::to_string_pretty(&database.verify()?)?);
        }
        Command::Backup { data_dir, output } => {
            let database = Database::open(DatabaseConfig::new(data_dir))?;
            println!(
                "{}",
                serde_json::to_string_pretty(&database.backup(&output)?)?
            );
        }
        Command::Checkpoint { data_dir } => {
            let database = Database::open(DatabaseConfig::new(data_dir))?;
            println!("{}", serde_json::to_string_pretty(&database.checkpoint()?)?);
        }
    }
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
