//! Physical staging boundary for the common logical package exporter.

use cognivium_common::{Result, StableError};
use cognivium_replication_api::{ReplicationBatch, ReplicationPage};

use crate::{
    export::RawExportPlan,
    publication::StagedPackage,
    store::{LocalPackageStore, LocalReplicationConfig},
};

/// Logical package limits supplied by one physical export owner.
///
/// Construction is checked so a third-party factory cannot silently disable
/// the common payload or manifest bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackageExportSinkLimits {
    maximum_manifest_bytes: u64,
    maximum_payload_bytes: u64,
}

impl PackageExportSinkLimits {
    pub fn new(maximum_manifest_bytes: u64, maximum_payload_bytes: u64) -> Result<Self> {
        if maximum_manifest_bytes == 0 || maximum_payload_bytes == 0 {
            return Err(StableError::new(
                "REPLICATION_EXPORT_PLAN",
                "replication export sink limits must be nonzero",
            ));
        }
        Ok(Self {
            maximum_manifest_bytes,
            maximum_payload_bytes,
        })
    }

    pub const fn maximum_manifest_bytes(self) -> u64 {
        self.maximum_manifest_bytes
    }

    pub const fn maximum_payload_bytes(self) -> u64 {
        self.maximum_payload_bytes
    }
}

/// Creates one private physical staging owner after common export admission.
///
/// Implementations may contain filesystem, envelope or KMS state, but none of
/// those types enter this interface. `begin_export_sink` must not publish a
/// package.
pub trait PackageExportSinkFactory: Send + Sync + std::fmt::Debug {
    fn limits(&self) -> PackageExportSinkLimits;

    fn begin_export_sink(&self, plan: &RawExportPlan) -> Result<Box<dyn PackageExportSink>>;
}

/// Consumes already described logical encoded pages and publishes one package.
///
/// `write_page` must not retain `encoded`. `publish` consumes the private
/// owner and must verify its physical staging against `batch` before durable,
/// no-replace visibility.
pub trait PackageExportSink: Send + std::fmt::Debug {
    fn write_page(&mut self, page: &ReplicationPage, encoded: &[u8]) -> Result<()>;

    fn publish(self: Box<Self>, batch: &ReplicationBatch) -> Result<()>;
}

impl PackageExportSinkFactory for LocalPackageStore {
    fn limits(&self) -> PackageExportSinkLimits {
        local_limits(self.config)
    }

    fn begin_export_sink(&self, plan: &RawExportPlan) -> Result<Box<dyn PackageExportSink>> {
        Ok(Box::new(StagedPackage::create(
            self.clone(),
            plan.maximum_payload_bytes,
            self.config.max_manifest_bytes,
        )?))
    }
}

impl PackageExportSink for StagedPackage {
    fn write_page(&mut self, page: &ReplicationPage, encoded: &[u8]) -> Result<()> {
        if page.encoded_offset != self.written_bytes()
            || usize::try_from(page.encoded_bytes).ok() != Some(encoded.len())
        {
            return Err(StableError::new(
                "REPLICATION_PACKAGE_CORRUPT",
                "replication export sink page differs from its logical descriptor",
            ));
        }
        self.write(encoded)
    }

    fn publish(mut self: Box<Self>, batch: &ReplicationBatch) -> Result<()> {
        StagedPackage::publish(&mut self, batch)
    }
}

fn local_limits(config: LocalReplicationConfig) -> PackageExportSinkLimits {
    // LocalPackageStore construction already validates both fields.
    PackageExportSinkLimits {
        maximum_manifest_bytes: config.max_manifest_bytes,
        maximum_payload_bytes: config.max_export_payload_bytes,
    }
}
