//! Engine ownership of recovery-pack provider selection and WAL anchor binding.
use super::*;
use cognivium_common::StableError;
use cognivium_recovery_pack_local::{
    PackDescriptor, PublishedPack, RecoveryPackConfig, RecoveryPackNamespaceCounters,
    RecoveryPackResources,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use cognivium_wal::WalRetentionAnchor;

#[allow(dead_code)] // Internal until v4 WAL retention publication consumes this binding.
pub(super) mod encrypted_anchor;

pub(super) const PROVIDER: &str = "cognivium.recovery-pack.local.v1";
const DIRECTORY: &str = "recovery";

pub(super) fn directory(database_dir: &Path) -> PathBuf {
    database_dir.join(DIRECTORY)
}

pub(super) fn anchor_from_descriptor(descriptor: &PackDescriptor) -> Result<WalRetentionAnchor> {
    let provider_descriptor = serde_json::to_value(descriptor)?;
    Ok(WalRetentionAnchor {
        commit_seq: descriptor.last_commit_seq,
        provider: PROVIDER.into(),
        artifact_path: format!("{DIRECTORY}/{}", descriptor.file_name),
        artifact_format_version: descriptor.format_version,
        artifact_bytes: descriptor.bytes,
        artifact_digest: descriptor.digest.clone(),
        first_commit_seq: descriptor.first_commit_seq,
        last_commit_seq: descriptor.last_commit_seq,
        record_count: descriptor.record_count,
        provider_descriptor,
    })
}

pub(super) fn descriptor_from_anchor(anchor: &WalRetentionAnchor) -> Result<PackDescriptor> {
    if anchor.provider != PROVIDER {
        return Err(Error::IncompatibleFormat(format!(
            "unsupported WAL retention provider {}",
            anchor.provider
        )));
    }
    let descriptor: PackDescriptor = serde_json::from_value(anchor.provider_descriptor.clone())
        .map_err(|error| corrupt_message(format!("invalid recovery pack descriptor: {error}")))?;
    let expected_path = format!("{DIRECTORY}/{}", descriptor.file_name);
    if anchor.commit_seq == 0
        || anchor.artifact_path != expected_path
        || anchor.artifact_format_version != descriptor.format_version
        || anchor.artifact_bytes != descriptor.bytes
        || anchor.artifact_digest != descriptor.digest
        || anchor.first_commit_seq != descriptor.first_commit_seq
        || anchor.last_commit_seq != descriptor.last_commit_seq
        || anchor.record_count != descriptor.record_count
        || descriptor.first_commit_seq != 1
        || descriptor.last_commit_seq != anchor.commit_seq
        || descriptor.record_count != anchor.commit_seq
    {
        return Err(corrupt_message(
            "WAL retention anchor and recovery pack descriptor disagree",
        ));
    }
    Ok(descriptor)
}

pub(super) fn visit(
    database_dir: &Path,
    config: &RecoveryPackConfig,
    descriptor: &PackDescriptor,
    resources: RecoveryPackResources<'_>,
    mut visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<cognivium_recovery_pack_local::PackInspection> {
    let mut callback_error = None;
    let result = cognivium_recovery_pack_local::visit_with_resources(
        &directory(database_dir),
        descriptor,
        config,
        resources,
        |seq, payload| match visitor(seq, payload) {
            Ok(()) => Ok(()),
            Err(error) => {
                callback_error = Some(error);
                Err(StableError::new(
                    "RECOVERY_PACK_VISITOR",
                    "recovery pack record validation failed",
                ))
            }
        },
    );
    match callback_error {
        Some(error) => Err(error),
        None => result.map_err(provider_error),
    }
}

pub(super) fn publish(
    database_dir: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    resources: RecoveryPackResources<'_>,
    #[cfg(feature = "fault-injection")] controller: Option<
        cognivium_recovery_pack_local::FaultController,
    >,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
) -> Result<PublishedPack> {
    let mut producer = Some(producer);
    let mut callback_error = None;
    let run = |provider_sink: &mut dyn FnMut(u64, &[u8]) -> cognivium_common::Result<()>| {
        let mut sink = |seq, payload: &[u8]| provider_sink(seq, payload).map_err(provider_error);
        match producer.take().expect("recovery pack producer called once")(&mut sink) {
            Ok(()) => Ok(()),
            Err(error) => {
                callback_error = Some(error);
                Err(StableError::new(
                    "RECOVERY_PACK_PRODUCER",
                    "recovery pack source traversal failed",
                ))
            }
        }
    };
    #[cfg(feature = "fault-injection")]
    let result = match controller {
        Some(controller) => cognivium_recovery_pack_local::publish_with_faults_and_resources(
            &directory(database_dir),
            config,
            last_commit_seq,
            run,
            controller,
            resources,
        ),
        None => cognivium_recovery_pack_local::publish_with_resources(
            &directory(database_dir),
            config,
            last_commit_seq,
            resources,
            run,
        ),
    };
    #[cfg(not(feature = "fault-injection"))]
    let result = cognivium_recovery_pack_local::publish_with_resources(
        &directory(database_dir),
        config,
        last_commit_seq,
        resources,
        run,
    );
    match callback_error {
        Some(error) => Err(error),
        None => result.map_err(provider_error),
    }
}

pub(super) fn provider_error(error: StableError) -> Error {
    if error.retryable || error.code == "DEVICE_CAPACITY" {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::RecoveryRequired {
            code: error.code,
            message: error.message,
        }
    }
}

pub(super) fn reconcile(
    database_dir: &Path,
    config: &RecoveryPackConfig,
    descriptor: Option<&PackDescriptor>,
    device_io: &DeviceIoGovernor,
    context: IoContext,
    counters: &RecoveryPackNamespaceCounters,
) -> Result<cognivium_recovery_pack_local::ReclaimReport> {
    cognivium_recovery_pack_local::reconcile_with_governor_and_counters(
        &directory(database_dir),
        descriptor.map(|value| value.file_name.as_str()),
        config,
        device_io,
        context,
        counters,
    )
    .map_err(provider_error)
}
