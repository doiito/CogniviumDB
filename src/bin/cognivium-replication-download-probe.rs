//! Test-only crash-resumable replication download process fixture.
use std::path::PathBuf;

use clap::{Parser, ValueEnum};
use cognivium_common::Digest;
use cognivium_replication_api::{
    LineageId, PackageWriter, REPLICATION_FORMAT_VERSION, ReplicationBatch, SourceId,
};
use cognivium_replication_local::{
    DownloadFaultController, DownloadFaultPoint, FaultAction, LocalPackageStore,
    LocalReplicationConfig, ReplicationRecord, encode_raw_page,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    InitialCrash,
    PageCrash,
    FinalCrash,
    Verify,
}

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    directory: PathBuf,
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long, default_value = "initial_directory_created")]
    point: String,
}

fn config() -> LocalReplicationConfig {
    LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..LocalReplicationConfig::default()
    }
}

fn fixture() -> (ReplicationBatch, Vec<Vec<u8>>) {
    let first = encode_raw_page(&[ReplicationRecord {
        commit_seq: 1,
        payload: b"process-page-one".to_vec(),
    }])
    .expect("valid first page");
    let second = encode_raw_page(&[ReplicationRecord {
        commit_seq: 2,
        payload: b"process-page-two".to_vec(),
    }])
    .expect("valid second page");
    let descriptors = vec![
        first.descriptor(0, 0).expect("valid first descriptor"),
        second
            .descriptor(1, first.bytes.len() as u64)
            .expect("valid second descriptor"),
    ];
    let pages = vec![first.bytes, second.bytes];
    let payload = pages.concat();
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: LineageId::parse("download-process-lineage").expect("valid lineage"),
        source_id: SourceId::parse("download-process-source").expect("valid source"),
        term: 1,
        seed_digest: Digest::blake3(b"download-process-seed"),
        first_commit_seq: 1,
        last_commit_seq: 2,
        record_count: 2,
        previous_package_digest: Digest::blake3(b"download-process-previous"),
        payload_bytes: payload.len() as u64,
        payload_digest: Digest::blake3(&payload),
        pages: descriptors,
        package_digest: Digest::blake3(b"download-process-pending"),
    };
    batch.package_digest = batch.canonical_digest();
    (batch, pages)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let store = LocalPackageStore::open(
        &args.directory,
        DeviceIoGovernor::new(IoGovernorConfig::default())?,
        config(),
    )?;
    let (batch, pages) = fixture();
    if matches!(args.mode, Mode::Verify) {
        let mut writer = store.begin_resumable(&batch)?;
        let verified_before = writer.verified_pages();
        for (descriptor, bytes) in batch.pages[verified_before as usize..]
            .iter()
            .zip(&pages[verified_before as usize..])
        {
            writer.write_page(descriptor, bytes)?;
        }
        Box::new(writer).finish()?;
        store.verify(&batch.package_digest)?;
        println!(
            "{}",
            serde_json::json!({"verified_before": verified_before, "published": true})
        );
        return Ok(());
    }

    let point: DownloadFaultPoint = serde_json::from_value(serde_json::Value::String(args.point))?;
    let controller = DownloadFaultController::default();
    match args.mode {
        Mode::InitialCrash => {
            controller.arm(point, 1, FaultAction::Exit)?;
            store.begin_resumable_with_faults(&batch, controller)?;
        }
        Mode::PageCrash => {
            let mut writer = store.begin_resumable_with_faults(&batch, controller.clone())?;
            controller.arm(point, 1, FaultAction::Exit)?;
            writer.write_page(&batch.pages[0], &pages[0])?;
        }
        Mode::FinalCrash => {
            let mut writer = store.begin_resumable_with_faults(&batch, controller.clone())?;
            for (descriptor, bytes) in batch.pages.iter().zip(&pages) {
                writer.write_page(descriptor, bytes)?;
            }
            controller.arm(point, 1, FaultAction::Exit)?;
            Box::new(writer).finish()?;
        }
        Mode::Verify => unreachable!(),
    }
    Err("armed download process exit was not reached".into())
}
