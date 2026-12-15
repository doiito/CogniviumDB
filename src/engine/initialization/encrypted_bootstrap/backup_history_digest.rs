//! Bind a restored encrypted history to its independently verified source.

use std::io::{self, Write};

use super::super::encrypted_history::EncryptedRecordSource;
use super::*;

const HISTORY_DOMAIN: &str = "cogniviumdb.encrypted.restore.history.v1";
const RECORD_DOMAIN: &str = "cogniviumdb.encrypted.restore.record.v1";

struct DigestWriter<'a>(&'a mut blake3::Hasher);

impl Write for DigestWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn authenticated_history_digest(
    source: &impl EncryptedRecordSource,
) -> Result<[u8; 32]> {
    let mut history = blake3::Hasher::new_derive_key(HISTORY_DOMAIN);
    history.update(&source.head().to_le_bytes());
    let mut records = 0_u64;
    let mut previous = None;
    let visited_head = source.visit_decoded(|record| {
        let seq = record.commit_seq();
        if previous.is_some_and(|last| seq <= last) {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted restore history records are not strictly ordered".into(),
            });
        }
        previous = Some(seq);
        records = records.checked_add(1).ok_or_else(|| Error::Corruption {
            offset: 0,
            reason: "encrypted restore history record count overflow".into(),
        })?;
        let mut record_hash = blake3::Hasher::new_derive_key(RECORD_DOMAIN);
        serde_json::to_writer(DigestWriter(&mut record_hash), &record)?;
        history.update(&seq.to_le_bytes());
        history.update(record_hash.finalize().as_bytes());
        Ok(())
    })?;
    if visited_head != source.head() {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted restore history head changed during digest".into(),
        });
    }
    history.update(&records.to_le_bytes());
    Ok(*history.finalize().as_bytes())
}

impl EncryptedBootstrap {
    pub(super) fn read_only_history_digest(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
    ) -> Result<[u8; 32]> {
        let wal = EncryptedWalReadOnly::open_existing_with_resources(
            &config.data_dir,
            resources.wal_resources(),
        )
        .map_err(crate::wal::map_error)?;
        let source = EncryptedReadOnlyHistorySource {
            wal: &wal,
            read: EncryptedHistoryReadContext {
                database_dir: &config.data_dir,
                pack_config: &config.recovery.pack,
                governor: &resources.governor,
                page_codecs: &replay.page_codecs,
                provider: resources.provider.as_ref(),
                root: &resources.root,
                memory: replay.catalog_memory,
            },
        };
        authenticated_history_digest(&source)
    }
}

impl EncryptedReplayedBootstrap {
    pub(super) fn private_history_digest(
        &self,
        config: &DatabaseConfig,
        replay: &EncryptedReplayResources<'_>,
    ) -> Result<[u8; 32]> {
        if config.data_dir != self.database_dir {
            return Err(Error::InvalidInput(
                "encrypted restore history digest uses another database path".into(),
            ));
        }
        let source = EncryptedHistorySource {
            wal: &*self.wal.access()?,
            database_dir: &self.database_dir,
            pack_config: &config.recovery.pack,
            governor: &self.backup_governor,
            page_codecs: &replay.page_codecs,
            provider: self.backup_provider.as_ref(),
            root: &self.backup_root,
            memory: replay.catalog_memory,
            root_lock: &self._lock,
            pack_owners: Some(PackHistory::Current(&self.pack_owners)),
        };
        authenticated_history_digest(&source)
    }
}
