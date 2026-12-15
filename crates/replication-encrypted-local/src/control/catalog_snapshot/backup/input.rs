//! Bare original-inode or immutable ciphertext input; caller governs reads.
use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use cognivium_common::{
    Deadline, MemoryReservation, Result, SharedMemoryBudget, positioned_io::PositionedRead,
};

use super::*;
use crate::control::EncryptedSourceControlSnapshot;
use crate::control_model::{FixedControlRole, fixed_control_identity};
use crate::framed_object::{FramedObjectBinding, FramedObjectWriter, open_fixed_object};

enum Input {
    Control(EncryptedSourceControlSnapshot, bool),
    Anchor(Vec<u8>),
}

/// Owned, cursor-independent original input. `physical_bytes` inspects the
/// actual original inode or buffer; it never echoes a captured expected EOF.
/// The caller must govern these bare operations using its cumulative account.
pub struct EncryptedSourceBackupInput {
    input: Input,
    _memory: MemoryReservation,
}

pub(super) const fn input_memory_bytes() -> usize {
    size_of::<EncryptedSourceBackupInput>() + 2 * size_of::<usize>()
}

impl std::fmt::Debug for EncryptedSourceBackupInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedSourceBackupInput")
            .finish_non_exhaustive()
    }
}

impl EncryptedSourceBackupInput {
    pub fn physical_bytes(&self) -> io::Result<u64> {
        match &self.input {
            Input::Control(snapshot, false) => snapshot.source_handle().0.source.physical_bytes(),
            Input::Control(snapshot, true) => snapshot
                .retention_handle()
                .expect("prepared retention input")
                .physical_source()
                .physical_bytes(),
            Input::Anchor(bytes) => Ok(bytes.len() as u64),
        }
    }
}

impl PositionedRead for EncryptedSourceBackupInput {
    fn physical_len(&self) -> io::Result<u64> {
        self.physical_bytes()
    }

    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        match &self.input {
            Input::Control(snapshot, false) => {
                snapshot.source_handle().0.source.read_at(output, offset)
            }
            Input::Control(snapshot, true) => snapshot
                .retention_handle()
                .expect("prepared retention input")
                .physical_source()
                .read_at(output, offset),
            Input::Anchor(bytes) => {
                let tail = usize::try_from(offset)
                    .ok()
                    .and_then(|start| bytes.get(start..))
                    .unwrap_or(&[]);
                let count = tail.len().min(output.len());
                output[..count].copy_from_slice(&tail[..count]);
                Ok(count)
            }
        }
    }
}

pub(super) fn control(
    snapshot: &EncryptedSourceControlSnapshot,
    retention: bool,
    memory: &SharedMemoryBudget,
) -> Result<Arc<EncryptedSourceBackupInput>> {
    let reservation = memory.reserve(input_memory_bytes())?;
    Ok(Arc::new(EncryptedSourceBackupInput {
        input: Input::Control(snapshot.clone(), retention),
        _memory: reservation,
    }))
}

pub(super) fn build_anchor(
    snapshot: &EncryptedSourceCatalogSnapshot,
    storage: &ControlStorage,
    anchor: &EncryptedBackupAnchor,
    policy: &Digest,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<(Arc<EncryptedSourceBackupInput>, FramedObjectBinding)> {
    let _workspace = memory.reserve(backup::anchor_memory_bytes(storage.store.config)?)?;
    let bytes = anchor.canonical_bytes(storage.store.config)?;
    let maximum = usize::try_from(maximum_physical_bytes(bytes.len() as u64)?)
        .map_err(|_| allocation("owned anchor physical bytes exceed address space"))?;
    let reservation = memory.reserve(
        maximum
            .checked_add(input_memory_bytes())
            .ok_or_else(|| allocation("owned anchor memory overflows"))?,
    )?;
    let mut physical = Vec::new();
    physical
        .try_reserve_exact(maximum)
        .map_err(|_| allocation("owned anchor buffer allocation failed"))?;
    if physical.capacity() > maximum {
        return Err(allocation("owned anchor buffer exceeded admission"));
    }
    let identity = fixed_control_identity(
        storage.store.database_id,
        storage.store.security_domain,
        FixedControlRole::BackupAnchor,
    )?;
    let buffer = BoundedBuffer {
        cursor: Cursor::new(physical),
        maximum,
        deadline,
    };
    let mut writer = FramedObjectWriter::new(
        buffer,
        storage.store.provider.as_ref(),
        &storage.store.active_key_id,
        identity,
        storage.store.config.max_backup_anchor_bytes,
        memory,
    )?;
    writer.write(&bytes)?;
    let (mut buffer, binding) = writer.finish(|_| deadline.check())?;
    if binding.logical_bytes != bytes.len() as u64
        || binding.logical_digest != *blake3::hash(&bytes).as_bytes()
    {
        return Err(corrupt("owned anchor logical binding differs"));
    }
    drop(bytes);
    buffer
        .seek(SeekFrom::Start(0))
        .map_err(crate::error::io_error)?;
    let mut slots = [""; crate::control::MAX_ALLOWED_KEY_IDS];
    let allowed = storage.fill_allowed(&mut slots)?;
    let opened = open_fixed_object(
        &mut buffer,
        storage.store.provider.as_ref(),
        allowed,
        storage.store.config.max_allowed_key_ids,
        identity,
        storage.store.config.max_backup_anchor_bytes,
        memory,
    )?;
    let source = snapshot.controls().source_handle();
    let decoded = EncryptedBackupAnchor::decode_canonical(
        opened.plaintext(),
        storage.store.database_id,
        storage.store.security_domain,
        &source.0.head,
        snapshot.controls().retention_handle().map(|r| r.head()),
        &storage.hook_trust_snapshot_digest,
        policy,
        allowed,
        storage.store.config,
    )?;
    if opened.binding() != binding || &decoded != anchor {
        return Err(corrupt("owned anchor semantic readback differs"));
    }
    drop(decoded);
    drop(opened);
    deadline.check()?;
    Ok((
        Arc::new(EncryptedSourceBackupInput {
            input: Input::Anchor(buffer.cursor.into_inner()),
            _memory: reservation,
        }),
        binding,
    ))
}

struct BoundedBuffer {
    cursor: Cursor<Vec<u8>>,
    maximum: usize,
    deadline: Deadline,
}

impl BoundedBuffer {
    fn check(&self) -> io::Result<()> {
        self.deadline.check().map_err(io::Error::other)
    }
}
impl Read for BoundedBuffer {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        self.check()?;
        self.cursor.read(output)
    }
}
impl Seek for BoundedBuffer {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.check()?;
        self.cursor.seek(position)
    }
}
impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.check()?;
        let end = self
            .cursor
            .position()
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("owned anchor offset overflows"))?;
        if end > self.maximum as u64 {
            return Err(io::Error::other("owned anchor exceeds prepaid buffer"));
        }
        self.cursor.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.check()
    }
}
