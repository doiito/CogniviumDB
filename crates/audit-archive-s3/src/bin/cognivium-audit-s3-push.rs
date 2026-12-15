use std::path::PathBuf;
use std::time::Duration;

use aws_config::timeout::TimeoutConfig;
use aws_config::{BehaviorVersion, Region};
use clap::Parser;
use cognivium_audit_archive::ArchiveStore;
use cognivium_audit_archive_s3::{S3Delivery, S3Ledger, S3Policy};

#[derive(Parser)]
#[command(about = "Deliver staged audit batches to versioned S3 Object Lock Compliance storage")]
struct Args {
    #[arg(long)]
    archive_dir: PathBuf,
    #[arg(long)]
    source: String,
    #[arg(long)]
    tenant: String,
    #[arg(long)]
    bucket: String,
    #[arg(long)]
    region: String,
    #[arg(long)]
    expected_owner: String,
    #[arg(long)]
    kms_key_arn: String,
    #[arg(long)]
    prefix: String,
    #[arg(long)]
    retain_days: u32,
    #[arg(long, default_value_t = 16)]
    max_batches: usize,
    #[arg(long, default_value_t = 120)]
    operation_timeout_secs: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if args.region.is_empty()
        || args.region.len() > 32
        || !args
            .region
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        || !(5..=300).contains(&args.operation_timeout_secs)
    {
        return Err("invalid AWS region or operation timeout".into());
    }
    let policy = S3Policy {
        bucket: args.bucket,
        expected_owner: args.expected_owner,
        kms_key_arn: args.kms_key_arn,
        prefix: args.prefix,
        retain_days: args.retain_days,
    };
    policy.validate()?;
    let archive = ArchiveStore::open(args.archive_dir, &args.source, &args.tenant)?;
    let mut ledger = S3Ledger::open(&archive, &policy)?;
    let timeout = TimeoutConfig::builder()
        .connect_timeout(Duration::from_secs(5))
        .operation_attempt_timeout(Duration::from_secs(args.operation_timeout_secs))
        .operation_timeout(Duration::from_secs(args.operation_timeout_secs))
        .build();
    let config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(args.region))
        .timeout_config(timeout)
        .load()
        .await;
    let delivery = S3Delivery::new(aws_sdk_s3::Client::new(&config), policy)?;
    let report = delivery
        .deliver_pending(&mut ledger, args.max_batches)
        .await?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}
