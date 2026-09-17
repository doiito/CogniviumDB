#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};

use cognivium_common::StableError;
use cognivium_replication_api::ReplicationBatch;
use cognivium_replication_http::{
    RemoteSourceStatus, ReplicationHttpClient, ReplicationHttpConfig, ReplicationHttpError,
    ReplicationMirrorError,
};
use cognivium_replication_local::{
    LocalMirrorControl, LocalPackageStore, LocalReplicationConfig, MirrorState,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MirrorLimits {
    pub maximum_packages: usize,
    pub maximum_records: u64,
    pub maximum_pages: usize,
    pub maximum_encoded_bytes: u64,
    pub maximum_decoded_bytes: u64,
}

impl Default for MirrorLimits {
    fn default() -> Self {
        Self {
            maximum_packages: 1_024,
            maximum_records: 100_000_000,
            maximum_pages: 1_048_576,
            maximum_encoded_bytes: 64 * 1024 * 1024 * 1024,
            maximum_decoded_bytes: 128 * 1024 * 1024 * 1024,
        }
    }
}

impl MirrorLimits {
    pub fn validate(self) -> Result<Self, MirrorError> {
        if self.maximum_packages == 0
            || self.maximum_records == 0
            || self.maximum_pages == 0
            || self.maximum_encoded_bytes == 0
            || self.maximum_decoded_bytes == 0
        {
            Err(MirrorError::Configuration(
                "all replication mirror limits must be nonzero".to_owned(),
            ))
        } else {
            Ok(self)
        }
    }
}

#[derive(Debug)]
pub struct MirrorConfig {
    pub http: ReplicationHttpConfig,
    pub spool: PathBuf,
    pub bootstrap_head: u64,
    pub limits: MirrorLimits,
    pub local: LocalReplicationConfig,
    pub io: IoGovernorConfig,
}

impl MirrorConfig {
    pub fn new(
        http: ReplicationHttpConfig,
        spool: impl Into<PathBuf>,
        bootstrap_head: u64,
    ) -> Self {
        Self {
            http,
            spool: spool.into(),
            bootstrap_head,
            limits: MirrorLimits::default(),
            local: LocalReplicationConfig::default(),
            io: IoGovernorConfig::default(),
        }
    }
}

#[derive(Debug, Error)]
pub enum MirrorError {
    #[error("replication mirror configuration is invalid: {0}")]
    Configuration(String),
    #[error(transparent)]
    Http(#[from] ReplicationHttpError),
    #[error(transparent)]
    Transfer(#[from] ReplicationMirrorError),
    #[error("replication mirror local state failed: {0}")]
    Local(#[from] StableError),
    #[error("replication mirror remote state is inconsistent: {0}")]
    Remote(String),
}

impl MirrorError {
    pub fn retryable(&self) -> bool {
        match self {
            Self::Http(value) => value.retryable(),
            Self::Transfer(value) => value.retryable(),
            Self::Configuration(_) | Self::Local(_) | Self::Remote(_) => false,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MirrorStopReason {
    CaughtUp,
    PackageLimit,
    ResourceLimit,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct MirrorSyncReceipt {
    pub origin: String,
    pub start_head: u64,
    pub mirrored_head: u64,
    pub remote_head: u64,
    pub packages: usize,
    pub records: u64,
    pub pages: usize,
    pub encoded_bytes: u64,
    pub decoded_bytes: u64,
    pub caught_up: bool,
    pub stop_reason: MirrorStopReason,
}

#[derive(Debug)]
pub struct MirrorSession {
    origin: String,
    client: ReplicationHttpClient,
    packages: LocalPackageStore,
    control: LocalMirrorControl,
    limits: MirrorLimits,
}

impl MirrorSession {
    pub async fn open(config: MirrorConfig) -> Result<Self, MirrorError> {
        validate_spool_path(&config.spool)?;
        let limits = config.limits.validate()?;
        let origin = config.http.base_url().as_str().to_owned();
        let client = ReplicationHttpClient::new(config.http)?;
        let governor = DeviceIoGovernor::new(config.io)?;
        let packages = LocalPackageStore::open(&config.spool, governor.clone(), config.local)?;
        match LocalMirrorControl::open(&config.spool, governor.clone(), config.local) {
            Ok(control) => {
                if control.state().bootstrap_head != config.bootstrap_head {
                    return Err(MirrorError::Configuration(
                        "bootstrap head differs from the durable mirror anchor".to_owned(),
                    ));
                }
                let status = client.source_status().await?;
                validate_remote(&origin, control.state(), &status)?;
                return Ok(Self {
                    origin,
                    client,
                    packages,
                    control,
                    limits,
                });
            }
            Err(value) if value.code == "REPLICATION_MIRROR_NOT_INITIALIZED" => {}
            Err(value) => return Err(value.into()),
        }
        let status = client.source_status().await?;
        if config.bootstrap_head > status.exported_head {
            return Err(MirrorError::Remote(
                "bootstrap head is ahead of the remote source".to_owned(),
            ));
        }
        let next = if config.bootstrap_head < status.exported_head {
            client.next_batch(config.bootstrap_head).await?
        } else {
            None
        };
        if config.bootstrap_head < status.exported_head && next.is_none() {
            return Err(MirrorError::Remote(
                "remote status is ahead but its next manifest is absent".to_owned(),
            ));
        }
        if let Some(batch) = &next {
            validate_batch_identity(&status, batch)?;
        }
        let last_package_digest = next.as_ref().map_or_else(
            || status.last_package_digest.clone(),
            |batch| batch.previous_package_digest.clone(),
        );
        let seed_digest = Some(status.seed_digest.clone());
        let bootstrap = MirrorState::bootstrap(
            origin.clone(),
            status.lineage_id.clone(),
            status.source_id.clone(),
            status.term,
            status.seed_base_commit_seq,
            config.bootstrap_head,
            last_package_digest,
            seed_digest,
        )?;
        let control = LocalMirrorControl::open_or_initialize(
            &config.spool,
            governor,
            config.local,
            bootstrap,
        )?;
        validate_remote(&origin, control.state(), &status)?;
        Ok(Self {
            origin,
            client,
            packages,
            control,
            limits,
        })
    }

    pub fn state(&self) -> &MirrorState {
        self.control.state()
    }

    pub fn spool(&self) -> &Path {
        self.packages.root()
    }

    pub async fn synchronize(&mut self) -> Result<MirrorSyncReceipt, MirrorError> {
        let status = self.client.source_status().await?;
        validate_remote(&self.origin, self.control.state(), &status)?;
        let start_head = self.control.state().mirrored_head;
        let mut totals = Totals::default();
        let stop_reason = loop {
            if self.control.state().mirrored_head == status.exported_head {
                break MirrorStopReason::CaughtUp;
            }
            if totals.packages == self.limits.maximum_packages {
                break MirrorStopReason::PackageLimit;
            }
            let head = self.control.state().mirrored_head;
            let Some(batch) = self.client.next_batch(head).await? else {
                return Err(MirrorError::Remote(
                    "remote status is ahead but its next manifest is absent".to_owned(),
                ));
            };
            validate_batch_identity(&status, &batch)?;
            self.control.state().admit(&batch)?;
            let candidate = totals.with_batch(&batch)?;
            if !candidate.within(self.limits) {
                if totals.packages == 0 {
                    return Err(MirrorError::Configuration(
                        "the next replication package exceeds the per-cycle resource limits"
                            .to_owned(),
                    ));
                }
                break MirrorStopReason::ResourceLimit;
            }
            self.client.mirror_batch(&self.packages, &batch).await?;
            self.control.record_published(&batch)?;
            totals = candidate;
        };
        let mirrored_head = self.control.state().mirrored_head;
        if mirrored_head == status.exported_head
            && self.control.state().last_package_digest != status.last_package_digest
        {
            return Err(MirrorError::Remote(
                "remote source changed its digest at the mirrored head".to_owned(),
            ));
        }
        Ok(MirrorSyncReceipt {
            origin: self.origin.clone(),
            start_head,
            mirrored_head,
            remote_head: status.exported_head,
            packages: totals.packages,
            records: totals.records,
            pages: totals.pages,
            encoded_bytes: totals.encoded_bytes,
            decoded_bytes: totals.decoded_bytes,
            caught_up: mirrored_head == status.exported_head,
            stop_reason,
        })
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct Totals {
    packages: usize,
    records: u64,
    pages: usize,
    encoded_bytes: u64,
    decoded_bytes: u64,
}

impl Totals {
    fn with_batch(self, batch: &ReplicationBatch) -> Result<Self, MirrorError> {
        let decoded = batch.pages.iter().try_fold(0_u64, |total, page| {
            total.checked_add(u64::from(page.decoded_bytes))
        });
        Ok(Self {
            packages: self.packages.checked_add(1).ok_or_else(limit_overflow)?,
            records: self
                .records
                .checked_add(batch.record_count)
                .ok_or_else(limit_overflow)?,
            pages: self
                .pages
                .checked_add(batch.pages.len())
                .ok_or_else(limit_overflow)?,
            encoded_bytes: self
                .encoded_bytes
                .checked_add(batch.payload_bytes)
                .ok_or_else(limit_overflow)?,
            decoded_bytes: self
                .decoded_bytes
                .checked_add(decoded.ok_or_else(limit_overflow)?)
                .ok_or_else(limit_overflow)?,
        })
    }

    fn within(self, limits: MirrorLimits) -> bool {
        self.packages <= limits.maximum_packages
            && self.records <= limits.maximum_records
            && self.pages <= limits.maximum_pages
            && self.encoded_bytes <= limits.maximum_encoded_bytes
            && self.decoded_bytes <= limits.maximum_decoded_bytes
    }
}

fn validate_spool_path(path: &Path) -> Result<(), MirrorError> {
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(MirrorError::Configuration(
            "spool must be an absolute UTF-8 path".to_owned(),
        ));
    }
    Ok(())
}

fn validate_remote(
    origin: &str,
    state: &MirrorState,
    status: &RemoteSourceStatus,
) -> Result<(), MirrorError> {
    if state.origin != origin
        || state.lineage_id != status.lineage_id
        || state.source_id != status.source_id
        || state.term != status.term
        || state.seed_base_commit_seq != status.seed_base_commit_seq
        || state.seed_digest.as_ref() != Some(&status.seed_digest)
        || state.mirrored_head > status.exported_head
        || (state.mirrored_head == status.exported_head
            && state.last_package_digest != status.last_package_digest)
    {
        return Err(MirrorError::Remote(
            "remote source identity, term, head or digest differs from the durable mirror"
                .to_owned(),
        ));
    }
    Ok(())
}

fn validate_batch_identity(
    status: &RemoteSourceStatus,
    batch: &ReplicationBatch,
) -> Result<(), MirrorError> {
    if batch.lineage_id != status.lineage_id
        || batch.source_id != status.source_id
        || batch.term != status.term
        || batch.seed_digest != status.seed_digest
        || batch.last_commit_seq > status.exported_head
    {
        return Err(MirrorError::Remote(
            "remote manifest differs from the advertised source identity or head".to_owned(),
        ));
    }
    Ok(())
}

fn limit_overflow() -> MirrorError {
    MirrorError::Configuration("replication mirror resource accounting overflows".to_owned())
}
