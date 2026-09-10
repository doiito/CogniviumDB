//! Test-only process fixture. Never built by the default production feature set.
use clap::{Parser, ValueEnum};
use cognivium_storage_api::{
    CheckpointRange, CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::{PayloadCompression, PointFilterPolicy};
use cognivium_storage_local::{FaultAction, FaultPoint, LocalStorage, LocalStorageConfig};
use cognivium_types::{CommitSeq, ResourceId};
use cogniviumdb::{
    api::{self, ApiKeys},
    engine::{Database, DatabaseConfig},
};
use std::{path::PathBuf, sync::Arc};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Seed,
    Crash,
    Verify,
    Serve,
}
#[derive(Debug, Clone, Copy, ValueEnum)]
enum Operation {
    Checkpoint,
    Range,
    Freeze,
    Compact,
    History,
}
#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    directory: PathBuf,
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long, value_enum, default_value = "checkpoint")]
    operation: Operation,
    #[arg(long, default_value = "before_install")]
    point: String,
    #[arg(long)]
    adaptive: bool,
    #[arg(long)]
    filtered: bool,
}

fn config(args: &Args) -> LocalStorageConfig {
    let mut config = LocalStorageConfig {
        compaction_fan_in: 16,
        base_segment_target_rows: 2,
        ..Default::default()
    };
    config.columnar.row_group_rows = 2;
    config.columnar.max_cached_row_group_bytes = 1;
    config.columnar.payload_compression = if args.adaptive {
        PayloadCompression::AdaptiveZstdLevel1
    } else {
        PayloadCompression::Raw
    };
    config.columnar.point_filter = if args.filtered {
        PointFilterPolicy::blocked_bloom12()
    } else {
        PointFilterPolicy::Off
    };
    config
}

fn write(storage: &LocalStorage, seq: u64) -> Result<(), Box<dyn std::error::Error>> {
    let batch = MutationBatch {
        mutations: ["a", "m", "z"]
            .into_iter()
            .map(|key| {
                Ok(Mutation {
                    resource_id: ResourceId::parse(key)?,
                    type_url: "fixture".into(),
                    schema_version: 1,
                    operation: MutationOperation::Put,
                    payload: vec![seq as u8; 4097],
                })
            })
            .collect::<cognivium_common::Result<_>>()?,
    };
    storage.publish(
        storage.prepare(&batch)?,
        CommitReceipt {
            commit_seq: CommitSeq(seq),
            durable_lsn: seq,
        },
    )?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let point: FaultPoint = serde_json::from_value(serde_json::Value::String(args.point.clone()))?;
    let mut config = config(&args);
    if matches!(args.mode, Mode::Serve) {
        config.freeze_rows = 1;
        let mut db_config = DatabaseConfig::new(&args.directory);
        db_config.storage = config;
        let db = Arc::new(Database::open(db_config)?);
        db.publication_faults().arm(point, 1, FaultAction::Error)?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        use std::io::Write;
        println!("{}", listener.local_addr()?);
        std::io::stdout().flush()?;
        axum::serve(
            listener,
            api::router(
                db,
                ApiKeys::parse("test-key-publication=tenant")?,
                1024 * 1024,
            ),
        )
        .await?;
        return Ok(());
    }
    if matches!(args.mode, Mode::Crash) && matches!(args.operation, Operation::Compact) {
        config.compaction_fan_in = 2;
    }
    let storage = LocalStorage::open_with_config(&args.directory, config)?;
    match args.mode {
        Mode::Seed => {
            assert_eq!(
                storage.head()?,
                CommitSeq(0),
                "fixture requires an empty database"
            );
            write(&storage, 1)?;
            storage.checkpoint(CommitSeq(1))?;
            write(&storage, 2)?;
            storage.flush_delta()?;
            if !matches!(args.operation, Operation::Freeze) {
                write(&storage, 3)?;
                storage.flush_delta()?;
            }
        }
        Mode::Crash => {
            if matches!(args.operation, Operation::Freeze) {
                write(&storage, 3)?;
            }
            storage
                .fault_controller()
                .arm(point, 1, FaultAction::Exit)?;
            match args.operation {
                Operation::Checkpoint => {
                    storage.checkpoint(CommitSeq(3))?;
                }
                Operation::Range => {
                    storage.checkpoint_range(
                        &CheckpointRange {
                            start: Some(ResourceId::parse("m")?),
                            end: Some(ResourceId::parse("n")?),
                        },
                        CommitSeq(3),
                    )?;
                }
                Operation::Freeze => {
                    storage.flush_delta()?;
                }
                Operation::Compact => {
                    storage.compact_delta()?;
                }
                Operation::History => {
                    storage.augment_history(CommitSeq(3), [])?;
                }
            }
            return Err("armed crash point was not reached".into());
        }
        Mode::Verify => {
            let head = storage.head()?.0;
            assert!(head == 3 || (matches!(args.operation, Operation::Freeze) && head == 2));
            for seq in 0..=head {
                let snapshot = storage.snapshot(CommitSeq(seq))?;
                for key in ["a", "m", "z"] {
                    assert_eq!(
                        snapshot.get(&ResourceId::parse(key)?)?,
                        (seq > 0).then(|| vec![seq as u8; 4097])
                    );
                }
                assert_eq!(
                    snapshot.scan_type("fixture")?.len(),
                    if seq > 0 { 3 } else { 0 }
                );
            }
            assert!(storage.is_write_healthy());
            println!(
                "{}",
                serde_json::json!({"head":head,"history_verified":true})
            );
        }
        Mode::Serve => unreachable!(),
    }
    Ok(())
}
