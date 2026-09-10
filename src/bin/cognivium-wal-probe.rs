//! Test-only independent process injection and real kernel-lock ownership fixture.
use clap::{Parser, ValueEnum};
use cognivium_storage_columnar::{PayloadCompression, PointFilterPolicy};
use cognivium_wal::{FaultAction, FaultController, FaultPoint, OpenMode, SegmentedWal, WalConfig};
use cogniviumdb::{
    Database, DatabaseConfig,
    api::{self, ApiKeys},
};
use std::{fs::OpenOptions, io::Write, path::PathBuf, sync::Arc};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Seed,
    Crash,
    Verify,
    Serve,
    Hold,
}
#[derive(Debug, Clone, Copy, ValueEnum)]
enum Operation {
    Append,
    Rotation,
    Upgrade,
    UpgradeEmpty,
    Initialization,
    Recovery,
}
#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    directory: PathBuf,
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long, value_enum, default_value = "append")]
    operation: Operation,
    #[arg(long, default_value = "before_data_sync")]
    point: String,
    #[arg(long, default_value_t = 1)]
    expected_head: u64,
    #[arg(long)]
    adaptive: bool,
    #[arg(long)]
    filtered: bool,
    #[arg(long, default_value = "auto")]
    crc32_kernel: cognivium_common::checksum::Crc32Mode,
}

fn wal_config() -> WalConfig {
    WalConfig {
        segment_bytes: 1024,
        ..Default::default()
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    cognivium_common::checksum::configure(args.crc32_kernel)?;
    let point: FaultPoint = serde_json::from_value(serde_json::Value::String(args.point.clone()))?;
    if matches!(args.mode, Mode::Serve | Mode::Hold) {
        let mut config = DatabaseConfig::new(&args.directory);
        config.storage.columnar.payload_compression = if args.adaptive {
            PayloadCompression::AdaptiveZstdLevel1
        } else {
            PayloadCompression::Raw
        };
        config.storage.columnar.point_filter = if args.filtered {
            PointFilterPolicy::blocked_bloom12()
        } else {
            PointFilterPolicy::Off
        };
        let db = Arc::new(Database::open(config)?);
        if matches!(args.mode, Mode::Hold) {
            println!("locked");
            std::io::stdout().flush()?;
            // Parent terminates the process. The kernel, not a Rust destructor, releases LOCK.
            std::future::pending::<()>().await;
        }
        db.wal_faults()?.arm(point, 1, FaultAction::Error)?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        println!("{}", listener.local_addr()?);
        std::io::stdout().flush()?;
        axum::serve(
            listener,
            api::router(db, ApiKeys::parse("test-key-wal=tenant")?, 1024 * 1024),
        )
        .await?;
        return Ok(());
    }
    match args.mode {
        Mode::Seed => {
            let (mut wal, frames) = SegmentedWal::open_with_config(
                &args.directory,
                wal_config(),
                OpenMode::InitializeEmpty,
            )?;
            assert!(frames.is_empty());
            if !matches!(args.operation, Operation::Initialization) {
                let payload = if matches!(args.operation, Operation::Rotation) {
                    vec![7; 1024]
                } else {
                    b"acknowledged".to_vec()
                };
                wal.append(1, &payload)?;
            }
        }
        Mode::Crash => {
            let controller = FaultController::default();
            if matches!(args.operation, Operation::Initialization) {
                controller.arm(point, 1, FaultAction::Exit)?;
                SegmentedWal::open_with_faults(
                    &args.directory,
                    wal_config(),
                    OpenMode::InitializeEmpty,
                    controller,
                )?;
            } else if matches!(args.operation, Operation::Recovery) {
                let path = args.directory.join("wal/WAL-000001.log");
                let mut file = OpenOptions::new().append(true).open(path)?;
                file.write_all(b"partial")?;
                file.sync_all()?;
                controller.arm(point, 1, FaultAction::Exit)?;
                SegmentedWal::open_with_faults(
                    &args.directory,
                    wal_config(),
                    OpenMode::Existing,
                    controller,
                )?;
            } else {
                let (mut wal, _) = SegmentedWal::open_with_config(
                    &args.directory,
                    wal_config(),
                    OpenMode::Existing,
                )?;
                wal.fault_controller().arm(point, 1, FaultAction::Exit)?;
                wal.append(wal.head() + 1, b"uncertain candidate")?;
            }
            return Err("armed exit was not reached".into());
        }
        Mode::Verify => {
            let (mut wal, frames) = SegmentedWal::open_with_config(
                &args.directory,
                wal_config(),
                OpenMode::OpenOrCreate,
            )?;
            assert_eq!(wal.head(), args.expected_head);
            assert_eq!(frames.len() as u64, args.expected_head);
            if args.expected_head > 0 {
                let expected = if matches!(args.operation, Operation::Rotation) {
                    vec![7; 1024]
                } else {
                    b"acknowledged".to_vec()
                };
                assert_eq!(frames[0].payload, expected);
            }
            if args.expected_head == 2 {
                assert_eq!(frames[1].payload, b"uncertain candidate");
            }
            assert!(wal.health().is_healthy());
            wal.append(args.expected_head + 1, b"after controlled reopen")?;
            assert_eq!(
                cognivium_wal::verify(&args.directory)?.len() as u64,
                args.expected_head + 1
            );
        }
        Mode::Serve | Mode::Hold => unreachable!(),
    }
    Ok(())
}
