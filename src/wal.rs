use std::path::{Path, PathBuf};

use cognivium_wal::{OpenMode, RecoveredFrame, SegmentedWal, WalConfig, WalHealth};

use crate::error::{Error, Result};
use crate::model::DurableRecord;

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub struct Wal {
    inner: SegmentedWal,
}

#[derive(Debug, serde::Serialize)]
pub struct WalSnapshot {
    pub publication: cognivium_common::publication::RecoveryStatus,
    pub head: u64,
    pub current_segment_id: u64,
    pub current_bytes: u64,
    pub sealed_segments: usize,
    pub manifest_format_version: u16,
    pub current_frame_version: u16,
    pub legacy_sealed_segments: usize,
    pub config: WalConfig,
}

impl Wal {
    pub fn open(database_dir: &Path) -> Result<(Self, Vec<DurableRecord>)> {
        Self::open_with_config(database_dir, WalConfig::default(), OpenMode::OpenOrCreate)
    }

    pub fn open_with_config(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
    ) -> Result<(Self, Vec<DurableRecord>)> {
        Self::decode(SegmentedWal::open_with_config(database_dir, config, mode).map_err(map_error)?)
    }

    #[cfg(feature = "fault-injection")]
    pub fn open_with_faults(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: cognivium_wal::FaultController,
    ) -> Result<(Self, Vec<DurableRecord>)> {
        Self::decode(
            SegmentedWal::open_with_faults(database_dir, config, mode, controller)
                .map_err(map_error)?,
        )
    }

    fn decode(
        (mut inner, frames): (SegmentedWal, Vec<RecoveredFrame>),
    ) -> Result<(Self, Vec<DurableRecord>)> {
        let records = decode_records(frames)?;
        let recovered_head = records.last().map_or(0, DurableRecord::commit_seq);
        inner
            .set_recovered_head(recovered_head)
            .map_err(map_error)?;
        Ok((Self { inner }, records))
    }

    pub fn append(&mut self, record: &DurableRecord) -> Result<()> {
        self.health().ensure_healthy().map_err(map_error)?;
        let payload = serde_json::to_vec(record)?;
        self.inner
            .append(record.commit_seq(), &payload)
            .map_err(map_error)
    }

    pub fn sync(&self) -> Result<()> {
        self.inner.sync().map_err(map_error)
    }

    pub fn health(&self) -> WalHealth {
        self.inner.health()
    }

    pub fn snapshot(&self) -> WalSnapshot {
        WalSnapshot {
            publication: self.health().status(),
            head: self.inner.head(),
            current_segment_id: self.inner.manifest().current_segment_id,
            current_bytes: self.inner.valid_len(),
            sealed_segments: self.inner.manifest().sealed.len(),
            manifest_format_version: self.inner.manifest().format_version,
            current_frame_version: self.inner.manifest().current_frame_version,
            legacy_sealed_segments: self
                .inner
                .manifest()
                .sealed
                .iter()
                .filter(|segment| segment.frame_version == 1)
                .count(),
            config: self.inner.config().clone(),
        }
    }

    #[cfg(feature = "fault-injection")]
    pub fn fault_controller(&self) -> cognivium_wal::FaultController {
        self.inner.fault_controller()
    }

    pub fn backup_files(&self) -> Result<Vec<PathBuf>> {
        self.health().ensure_healthy().map_err(map_error)?;
        let current = self.inner.current_path();
        let directory = current.parent().expect("WAL path has parent");
        let mut files = vec![directory.join("MANIFEST.json")];
        files.extend(
            self.inner
                .manifest()
                .sealed
                .iter()
                .map(|segment| directory.join(format!("WAL-{:06}.log", segment.id))),
        );
        files.push(current);
        Ok(files)
    }
}

pub fn verify_database(database_dir: &Path) -> Result<Vec<DurableRecord>> {
    verify_with_config(database_dir, &WalConfig::default())
}

pub fn verify_with_config(database_dir: &Path, config: &WalConfig) -> Result<Vec<DurableRecord>> {
    decode_records(
        cognivium_wal::inspect(database_dir, config)
            .map_err(map_error)?
            .frames,
    )
}

fn decode_records(frames: Vec<RecoveredFrame>) -> Result<Vec<DurableRecord>> {
    frames
        .into_iter()
        .enumerate()
        .map(|(ordinal, frame)| {
            let record: DurableRecord =
                serde_json::from_slice(&frame.payload).map_err(|error| Error::Corruption {
                    offset: frame.offset,
                    reason: format!(
                        "segment {} contains an invalid durable record: {error}",
                        frame.segment_id
                    ),
                })?;
            if Some(frame.commit_seq) != (ordinal as u64).checked_add(1)
                || record.commit_seq() != frame.commit_seq
            {
                return Err(Error::Corruption {
                    offset: frame.offset,
                    reason: format!(
                        "segment {} durable record sequence differs from physical frame ordinal",
                        frame.segment_id
                    ),
                });
            }
            Ok(record)
        })
        .collect()
}

pub(crate) fn map_error(error: cognivium_common::StableError) -> Error {
    if matches!(
        error.code.as_str(),
        "WAL_RECOVERY_REQUIRED" | "WAL_LEGACY_TAIL_AMBIGUOUS"
    ) {
        Error::RecoveryRequired {
            code: error.code,
            message: error.message,
        }
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if error.code == "INCOMPATIBLE_FORMAT" {
        Error::IncompatibleFormat(error.message)
    } else if error.code == "FRAME_TOO_LARGE" || error.code == "INVALID_CONFIG" {
        Error::InvalidInput(error.message)
    } else {
        Error::Corruption {
            offset: 0,
            reason: format!("{}: {}", error.code, error.message),
        }
    }
}
