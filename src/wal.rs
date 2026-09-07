use std::path::{Path, PathBuf};

use cognivium_wal::SegmentedWal;

use crate::error::{Error, Result};
use crate::model::DurableRecord;

const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug)]
pub struct Wal {
    inner: SegmentedWal,
}

impl Wal {
    pub fn open(database_dir: &Path) -> Result<(Self, Vec<DurableRecord>)> {
        let (mut inner, frames) =
            SegmentedWal::open(database_dir, DEFAULT_SEGMENT_BYTES).map_err(map_error)?;
        let records: Vec<DurableRecord> = frames
            .into_iter()
            .map(|frame| {
                serde_json::from_slice(&frame.payload).map_err(|error| Error::Corruption {
                    offset: frame.offset,
                    reason: format!(
                        "segment {} contains an invalid durable record: {error}",
                        frame.segment_id
                    ),
                })
            })
            .collect::<Result<_>>()?;
        let recovered_head = records.last().map_or(0, DurableRecord::commit_seq);
        inner
            .set_recovered_head(recovered_head)
            .map_err(map_error)?;
        Ok((Self { inner }, records))
    }

    pub fn append(&mut self, record: &DurableRecord) -> Result<()> {
        let payload = serde_json::to_vec(record)?;
        self.inner
            .append(record.commit_seq(), &payload)
            .map_err(map_error)
    }

    pub fn sync(&self) -> Result<()> {
        self.inner.sync().map_err(map_error)
    }

    pub fn backup_files(&self) -> Vec<PathBuf> {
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
        files
    }
}

pub fn verify_database(database_dir: &Path) -> Result<Vec<DurableRecord>> {
    cognivium_wal::verify(database_dir)
        .map_err(map_error)?
        .into_iter()
        .map(|frame| {
            serde_json::from_slice(&frame.payload).map_err(|error| Error::Corruption {
                offset: frame.offset,
                reason: format!(
                    "segment {} contains an invalid durable record: {error}",
                    frame.segment_id
                ),
            })
        })
        .collect()
}

fn map_error(error: cognivium_common::StableError) -> Error {
    if error.code == "INCOMPATIBLE_FORMAT" {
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
