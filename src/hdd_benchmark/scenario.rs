//! Composition state machine for one operational HDD benchmark sample.

use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use cognivium_common::{Result as StableResult, StableError};
use cognivium_replication_api::{ReplicationBatch, ReplicationPage};
use cognivium_replication_local::hdd_benchmark::{HddArm, HddArmHooks, HddArmReceipt, run_hdd_arm};

use super::cache::{CacheController, CacheFileSpec, CachePlan, CacheReceipt, PreparedCache};
use super::foreground::{ForegroundReceipt, ForegroundSession, ForegroundWorkload};
use crate::{Error, Result};

mod sealed {
    pub trait Sealed {}
}

pub trait HddPageSource: sealed::Sealed + std::fmt::Debug + Send {
    fn cache_plan(&self) -> &CachePlan;
    fn materialize(&mut self, page: &ReplicationPage) -> StableResult<Vec<u8>>;
}

impl sealed::Sealed for PersistentPackageSource {}

#[derive(Debug)]
pub struct PersistentPackageSource {
    file: File,
    plan: CachePlan,
    payload_bytes: u64,
}

impl PersistentPackageSource {
    pub fn open(
        root: impl AsRef<Path>,
        payload_path: impl AsRef<Path>,
        batch: &ReplicationBatch,
    ) -> Result<Self> {
        batch.validate().map_err(stable_error)?;
        let payload_path = payload_path.as_ref();
        let metadata = fs::symlink_metadata(payload_path)?;
        if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
            return Err(invalid("persistent package source is not a regular file"));
        }
        if metadata.len() != batch.payload_bytes {
            return Err(invalid(
                "persistent package source length differs from its manifest",
            ));
        }
        let plan = CachePlan::new(
            root,
            vec![CacheFileSpec {
                path: fs::canonicalize(payload_path)?,
                bytes: batch.payload_bytes,
                digest: batch.payload_digest.clone(),
            }],
        )?;
        Ok(Self {
            file: File::open(payload_path)?,
            plan,
            payload_bytes: batch.payload_bytes,
        })
    }
}

impl HddPageSource for PersistentPackageSource {
    fn cache_plan(&self) -> &CachePlan {
        &self.plan
    }

    fn materialize(&mut self, page: &ReplicationPage) -> StableResult<Vec<u8>> {
        let end = page
            .encoded_offset
            .checked_add(u64::from(page.encoded_bytes))
            .ok_or_else(|| stable_limit("persistent page range overflows"))?;
        if end > self.payload_bytes {
            return Err(stable_limit(
                "persistent page range exceeds its package source",
            ));
        }
        self.file
            .seek(SeekFrom::Start(page.encoded_offset))
            .map_err(stable_io)?;
        let mut bytes = vec![0_u8; page.encoded_bytes as usize];
        self.file.read_exact(&mut bytes).map_err(stable_io)?;
        Ok(bytes)
    }
}

#[derive(Debug, Clone)]
pub struct ScenarioSampleReceipt {
    pub cache: CacheReceipt,
    pub foreground: ForegroundReceipt,
    pub replication: HddArmReceipt,
}

pub fn run_scenario_sample(
    workspace: &Path,
    batch: &ReplicationBatch,
    arm: HddArm,
    source: &mut dyn HddPageSource,
    cache: &dyn CacheController,
    foreground: &dyn ForegroundWorkload,
) -> Result<ScenarioSampleReceipt> {
    if source.cache_plan().prepared_bytes() != batch.payload_bytes {
        return Err(invalid(
            "cache plan does not cover the encoded replication package",
        ));
    }
    let cache_plan = source.cache_plan().clone();
    let mut hooks = ScenarioHooks::new(cache, &cache_plan, foreground);
    let replication = run_hdd_arm(
        workspace,
        batch,
        arm,
        &mut |page| source.materialize(page),
        &mut hooks,
    )
    .map_err(stable_error)?;
    let (cache, foreground) = hooks.take_receipts()?;
    Ok(ScenarioSampleReceipt {
        cache,
        foreground,
        replication,
    })
}

#[derive(Debug)]
struct ScenarioHooks<'a> {
    cache_controller: &'a dyn CacheController,
    cache_plan: &'a CachePlan,
    foreground_workload: &'a dyn ForegroundWorkload,
    cache_session: Option<Box<dyn PreparedCache>>,
    foreground_session: Option<Box<dyn ForegroundSession>>,
    cache_receipt: Option<CacheReceipt>,
    foreground_receipt: Option<ForegroundReceipt>,
}

impl<'a> ScenarioHooks<'a> {
    fn new(
        cache_controller: &'a dyn CacheController,
        cache_plan: &'a CachePlan,
        foreground_workload: &'a dyn ForegroundWorkload,
    ) -> Self {
        Self {
            cache_controller,
            cache_plan,
            foreground_workload,
            cache_session: None,
            foreground_session: None,
            cache_receipt: None,
            foreground_receipt: None,
        }
    }

    fn take_receipts(&mut self) -> Result<(CacheReceipt, ForegroundReceipt)> {
        let cache = self
            .cache_receipt
            .take()
            .ok_or_else(|| invalid("scenario cache receipt is missing"))?;
        let foreground = self
            .foreground_receipt
            .take()
            .ok_or_else(|| invalid("scenario foreground receipt is missing"))?;
        Ok((cache, foreground))
    }
}

impl HddArmHooks for ScenarioHooks<'_> {
    fn before_arm(&mut self, _root: &Path, _batch: &ReplicationBatch) -> StableResult<()> {
        if self.cache_session.is_some() || self.foreground_session.is_some() {
            return Err(stable_state("scenario hooks were started more than once"));
        }
        self.cache_session = Some(
            self.cache_controller
                .prepare(self.cache_plan)
                .map_err(scenario_error)?,
        );
        match self.foreground_workload.start() {
            Ok(session) => {
                self.foreground_session = Some(session);
                Ok(())
            }
            Err(error) => {
                self.cache_session.take();
                Err(scenario_error(error))
            }
        }
    }

    fn before_verify(
        &mut self,
        _root: &Path,
        _store: &cognivium_replication_local::LocalPackageStore,
        _batch: &ReplicationBatch,
    ) -> StableResult<()> {
        let foreground = self
            .foreground_session
            .take()
            .ok_or_else(|| stable_state("scenario foreground session is missing"))?
            .finish()
            .map_err(scenario_error)?;
        let cache = self
            .cache_session
            .take()
            .ok_or_else(|| stable_state("scenario cache session is missing"))?
            .finish()
            .map_err(scenario_error)?;
        self.foreground_receipt = Some(foreground);
        self.cache_receipt = Some(cache);
        Ok(())
    }
}

fn scenario_error(error: Error) -> StableError {
    StableError::new("HDD_SCENARIO_REJECTED", error.to_string())
}

fn stable_error(error: StableError) -> Error {
    Error::CodedConflict {
        code: error.code,
        message: error.message,
    }
}

fn stable_state(message: &str) -> StableError {
    StableError::new("HDD_SCENARIO_STATE", message)
}

fn stable_limit(message: &str) -> StableError {
    StableError::new("HDD_SCENARIO_SOURCE_LIMIT", message)
}

fn stable_io(error: std::io::Error) -> StableError {
    StableError::new("HDD_SCENARIO_SOURCE_IO", error.to_string())
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::Digest;
    use cognivium_replication_api::{
        LineageId, REPLICATION_FORMAT_VERSION, ReplicationCodec, SourceId,
    };
    use cognivium_replication_local::{ReplicationRecord, encode_raw_page};

    use crate::hdd_benchmark::cache::{WarmVerifiedPreread, ZeroBlockReadSampler};
    use crate::hdd_benchmark::foreground::IdleQd1Workload;

    #[test]
    fn composed_sample_reads_persistent_source_and_closes_both_sessions() {
        let directory = tempfile::tempdir().unwrap();
        let source_root = directory.path().join("source");
        let workspace = directory.path().join("workspace");
        fs::create_dir(&source_root).unwrap();
        fs::create_dir(&workspace).unwrap();
        let (batch, payload) = fixture();
        let payload_path = source_root.join("payload.bin");
        fs::write(&payload_path, payload).unwrap();
        let mut source =
            PersistentPackageSource::open(&source_root, &payload_path, &batch).unwrap();
        let cache = WarmVerifiedPreread::new(Box::<ZeroBlockReadSampler>::default());
        let receipt = run_scenario_sample(
            &workspace,
            &batch,
            HddArm::Resume50,
            &mut source,
            &cache,
            &IdleQd1Workload,
        )
        .unwrap();
        assert_eq!(receipt.cache.prepared_bytes, batch.payload_bytes);
        assert_eq!(receipt.foreground.operations, 0);
        assert_eq!(receipt.replication.recovery_verified_pages, Some(2));
        assert!(fs::read_dir(&workspace).unwrap().next().is_none());
    }

    #[test]
    fn persistent_source_rejects_content_damage_before_arm_execution() {
        let directory = tempfile::tempdir().unwrap();
        let source_root = directory.path().join("source");
        let workspace = directory.path().join("workspace");
        fs::create_dir(&source_root).unwrap();
        fs::create_dir(&workspace).unwrap();
        let (batch, mut payload) = fixture();
        payload[0] ^= 0x80;
        let payload_path = source_root.join("payload.bin");
        fs::write(&payload_path, payload).unwrap();
        let mut source =
            PersistentPackageSource::open(&source_root, &payload_path, &batch).unwrap();
        let cache = WarmVerifiedPreread::new(Box::<ZeroBlockReadSampler>::default());
        assert!(
            run_scenario_sample(
                &workspace,
                &batch,
                HddArm::FinalSync,
                &mut source,
                &cache,
                &IdleQd1Workload,
            )
            .is_err()
        );
        assert!(fs::read_dir(&workspace).unwrap().next().is_some());
    }

    fn fixture() -> (ReplicationBatch, Vec<u8>) {
        let mut payload = Vec::new();
        let mut pages = Vec::new();
        for ordinal in 0..4_u32 {
            let commit_seq = u64::from(ordinal) + 1;
            let page = encode_raw_page(&[ReplicationRecord {
                commit_seq,
                payload: vec![ordinal as u8; 1024],
            }])
            .unwrap();
            let offset = payload.len() as u64;
            payload.extend_from_slice(&page.bytes);
            pages.push(ReplicationPage {
                ordinal,
                first_commit_seq: commit_seq,
                last_commit_seq: commit_seq,
                encoded_offset: offset,
                encoded_bytes: page.bytes.len() as u32,
                decoded_bytes: page.bytes.len() as u32,
                codec: ReplicationCodec::Raw,
                decoded_crc32: page.decoded_crc32,
            });
        }
        let mut batch = ReplicationBatch {
            format_version: REPLICATION_FORMAT_VERSION,
            lineage_id: LineageId::parse("scenario-runner").unwrap(),
            source_id: SourceId::parse("scenario-source").unwrap(),
            term: 1,
            seed_digest: Digest::blake3(b"scenario-seed"),
            first_commit_seq: 1,
            last_commit_seq: 4,
            record_count: 4,
            previous_package_digest: Digest::blake3(b"scenario-anchor"),
            payload_bytes: payload.len() as u64,
            payload_digest: Digest::blake3(&payload),
            pages,
            package_digest: Digest::blake3(b"pending"),
        };
        batch.package_digest = batch.canonical_digest();
        batch.validate().unwrap();
        (batch, payload)
    }
}
