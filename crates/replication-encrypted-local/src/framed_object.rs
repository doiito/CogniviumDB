use std::fmt;
use std::io::{Read, Seek, SeekFrom, Write};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget};
use cognivium_envelope_crypto::{
    Header, KeyProvider, MAX_FRAME_PLAINTEXT_BYTES, MAX_HEADER_BYTES, MAX_KEY_ID_BYTES,
    ObjectIdentity, Opener, SEALED_FRAME_OVERHEAD_BYTES, Sealer, new_immutable_staging_pair_for,
    new_opener_for,
};
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

use crate::error::{allocation, corrupt, crypto_error, io_error, key_error, limit};

const MAGIC: &[u8; 8] = b"CGVRPF01";
const VERSION: u16 = 1;
const PREFIX_BYTES: usize = 8 + 2 + 4;
const TERMINAL_MAGIC: &[u8; 8] = b"CGVRPEND";
const TERMINAL_BYTES: usize = 8 + 2 + 2 + 8 + 4 + 32;
const MIN_HEADER_BYTES: u32 = 80;
const MEMORY_ENVELOPE_BYTES: usize = 4096;
const MAX_FIXED_KEY_IDS: usize = 17;

pub const FRAMED_OBJECT_MEMORY_HARD_BYTES: usize = MAX_FRAME_PLAINTEXT_BYTES
    + SEALED_FRAME_OVERHEAD_BYTES
    + 4 * MAX_HEADER_BYTES
    + MEMORY_ENVELOPE_BYTES;

#[derive(Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FramedObjectBinding {
    pub logical_bytes: u64,
    pub logical_digest: [u8; 32],
    pub physical_bytes: u64,
    pub physical_digest: [u8; 32],
    pub header_bytes: u32,
    pub header_digest: [u8; 32],
    pub terminal_digest: [u8; 32],
    pub data_frames: u32,
}

impl fmt::Debug for FramedObjectBinding {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FramedObjectBinding")
            .field("logical_bytes", &self.logical_bytes)
            .field("physical_bytes", &self.physical_bytes)
            .field("header_bytes", &self.header_bytes)
            .field("data_frames", &self.data_frames)
            .finish_non_exhaustive()
    }
}

impl FramedObjectBinding {
    pub fn validate(self, maximum_logical_bytes: u64) -> Result<Self> {
        let expected_frames = data_frame_count(self.logical_bytes)?;
        let expected_physical = exact_physical_bytes(self.logical_bytes, self.header_bytes)?;
        if self.logical_bytes > maximum_logical_bytes
            || self.header_bytes < MIN_HEADER_BYTES
            || self.header_bytes as usize > MAX_HEADER_BYTES
            || self.data_frames != expected_frames
            || self.physical_bytes != expected_physical
            || self.logical_digest == [0; 32]
            || self.physical_digest == [0; 32]
            || self.header_digest == [0; 32]
            || self.terminal_digest == [0; 32]
        {
            return Err(corrupt(
                "encrypted replication object binding is inconsistent",
            ));
        }
        Ok(self)
    }
}

pub fn maximum_physical_bytes(logical_bytes: u64) -> Result<u64> {
    exact_physical_bytes(
        logical_bytes,
        u32::try_from(MAX_HEADER_BYTES)
            .map_err(|_| limit("encrypted replication header bound exceeds u32"))?,
    )
}

pub(crate) fn exact_physical_bytes(logical_bytes: u64, header_bytes: u32) -> Result<u64> {
    let frames = u64::from(data_frame_count(logical_bytes)?);
    (PREFIX_BYTES as u64)
        .checked_add(u64::from(header_bytes))
        .and_then(|bytes| bytes.checked_add(logical_bytes))
        .and_then(|bytes| {
            frames
                .checked_mul(SEALED_FRAME_OVERHEAD_BYTES as u64)
                .and_then(|overhead| bytes.checked_add(overhead))
        })
        .and_then(|bytes| bytes.checked_add((TERMINAL_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64))
        .ok_or_else(|| limit("encrypted replication object physical bound overflows"))
}

fn data_frame_count(logical_bytes: u64) -> Result<u32> {
    let frames = logical_bytes.div_ceil(MAX_FRAME_PLAINTEXT_BYTES as u64);
    u32::try_from(frames).map_err(|_| limit("encrypted replication object frame count exceeds u32"))
}

pub(crate) struct FramedObjectWriter<F> {
    file: F,
    sealer: Sealer,
    readback: Opener,
    buffer: Zeroizing<Vec<u8>>,
    logical_hasher: blake3::Hasher,
    logical_bytes: u64,
    physical_bytes: u64,
    data_frames: u32,
    header: Vec<u8>,
    header_digest: [u8; 32],
    maximum_logical_bytes: u64,
    _memory: MemoryReservation,
    failed: bool,
}

pub(crate) struct FramedObjectReader<F> {
    file: F,
    opener: Opener,
    binding: FramedObjectBinding,
    data_start: u64,
    buffer: Zeroizing<Vec<u8>>,
    _memory: MemoryReservation,
}

pub(crate) struct OpenedFixedObject {
    plaintext: Zeroizing<Vec<u8>>,
    binding: FramedObjectBinding,
    key_id: String,
    _memory: MemoryReservation,
}

impl fmt::Debug for OpenedFixedObject {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OpenedFixedObject")
            .field("logical_bytes", &self.binding.logical_bytes)
            .field("physical_bytes", &self.binding.physical_bytes)
            .field("data_frames", &self.binding.data_frames)
            .finish_non_exhaustive()
    }
}

impl OpenedFixedObject {
    pub(crate) fn plaintext(&self) -> &[u8] {
        &self.plaintext
    }

    pub(crate) const fn binding(&self) -> FramedObjectBinding {
        self.binding
    }

    pub(crate) fn key_id(&self) -> &str {
        &self.key_id
    }
}

impl<F> fmt::Debug for FramedObjectReader<F> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FramedObjectReader")
            .field("logical_bytes", &self.binding.logical_bytes)
            .field("physical_bytes", &self.binding.physical_bytes)
            .field("data_frames", &self.binding.data_frames)
            .finish_non_exhaustive()
    }
}

impl<F> fmt::Debug for FramedObjectWriter<F> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FramedObjectWriter")
            .field("logical_bytes", &self.logical_bytes)
            .field("data_frames", &self.data_frames)
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}

impl<F: Read + Write + Seek> FramedObjectWriter<F> {
    pub(crate) fn new(
        mut file: F,
        provider: &dyn KeyProvider,
        expected_key_id: &str,
        identity: ObjectIdentity,
        maximum_logical_bytes: u64,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        maximum_physical_bytes(maximum_logical_bytes)?;
        let reservation = memory.reserve(FRAMED_OBJECT_MEMORY_HARD_BYTES)?;
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(MAX_FRAME_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES)
            .map_err(|_| allocation("encrypted replication frame buffer allocation failed"))?;
        if buffer.capacity() > MAX_FRAME_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES {
            return Err(allocation(
                "encrypted replication frame buffer exceeded its admitted capacity",
            ));
        }
        if file.seek(SeekFrom::End(0)).map_err(io_error)? != 0 {
            return Err(corrupt(
                "encrypted replication object staging file is not empty",
            ));
        }
        let (sealer, readback) =
            new_immutable_staging_pair_for(provider, expected_key_id, identity)
                .map_err(key_error)?;
        let header = sealer.header().encoded().to_vec();
        let header_bytes = u32::try_from(header.len())
            .map_err(|_| limit("encrypted replication header exceeds u32"))?;
        let mut prefix = [0_u8; PREFIX_BYTES];
        prefix[..8].copy_from_slice(MAGIC);
        prefix[8..10].copy_from_slice(&VERSION.to_le_bytes());
        prefix[10..14].copy_from_slice(&header_bytes.to_le_bytes());
        file.write_all(&prefix).map_err(io_error)?;
        file.write_all(&header).map_err(io_error)?;
        let physical_bytes = (PREFIX_BYTES as u64)
            .checked_add(header.len() as u64)
            .ok_or_else(|| limit("encrypted replication header length overflows"))?;
        let header_digest = *blake3::hash(&header).as_bytes();
        Ok(Self {
            file,
            sealer,
            readback,
            buffer: Zeroizing::new(buffer),
            logical_hasher: blake3::Hasher::new(),
            logical_bytes: 0,
            physical_bytes,
            data_frames: 0,
            header,
            header_digest,
            maximum_logical_bytes,
            _memory: reservation,
            failed: false,
        })
    }

    pub(crate) fn write(&mut self, mut bytes: &[u8]) -> Result<()> {
        if self.failed {
            return Err(corrupt("encrypted replication object writer is poisoned"));
        }
        let added = u64::try_from(bytes.len())
            .map_err(|_| limit("encrypted replication write exceeds address space"))?;
        if self
            .logical_bytes
            .checked_add(added)
            .is_none_or(|total| total > self.maximum_logical_bytes)
        {
            return Err(limit(
                "encrypted replication object exceeds its logical byte limit",
            ));
        }
        let result = (|| {
            while !bytes.is_empty() {
                let count = bytes
                    .len()
                    .min(MAX_FRAME_PLAINTEXT_BYTES - self.buffer.len());
                let fragment = &bytes[..count];
                self.buffer.extend_from_slice(fragment);
                self.logical_hasher.update(fragment);
                self.logical_bytes += count as u64;
                bytes = &bytes[count..];
                if self.buffer.len() == MAX_FRAME_PLAINTEXT_BYTES {
                    self.seal_buffer()?;
                }
            }
            Ok(())
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub(crate) fn finish(
        mut self,
        sync: impl FnOnce(&mut F) -> Result<()>,
    ) -> Result<(F, FramedObjectBinding)> {
        if self.failed {
            return Err(corrupt("encrypted replication object writer is poisoned"));
        }
        if !self.buffer.is_empty() {
            self.seal_buffer()?;
        }
        let logical_digest = *self.logical_hasher.clone().finalize().as_bytes();
        let terminal = terminal_bytes(self.logical_bytes, self.data_frames, logical_digest);
        self.buffer.extend_from_slice(&terminal);
        self.sealer
            .seal_next_in_place(&mut self.buffer)
            .map_err(crypto_error)?;
        let terminal_digest = *blake3::hash(&self.buffer).as_bytes();
        let terminal_offset = self.physical_bytes;
        self.file.write_all(&self.buffer).map_err(io_error)?;
        self.physical_bytes = self
            .physical_bytes
            .checked_add(self.buffer.len() as u64)
            .ok_or_else(|| limit("encrypted replication physical bytes overflow"))?;
        self.buffer.zeroize();
        self.buffer.clear();
        self.file.flush().map_err(io_error)?;
        sync(&mut self.file)?;
        let physical_digest =
            self.verify_readback(logical_digest, terminal_offset, terminal_digest)?;
        let header_bytes = u32::try_from(self.header.len())
            .map_err(|_| limit("encrypted replication header exceeds u32"))?;
        let binding = FramedObjectBinding {
            logical_bytes: self.logical_bytes,
            logical_digest,
            physical_bytes: self.physical_bytes,
            physical_digest,
            header_bytes,
            header_digest: self.header_digest,
            terminal_digest,
            data_frames: self.data_frames,
        }
        .validate(self.maximum_logical_bytes)?;
        Ok((self.file, binding))
    }

    fn seal_buffer(&mut self) -> Result<()> {
        if self.buffer.is_empty() || self.buffer.len() > MAX_FRAME_PLAINTEXT_BYTES {
            return Err(corrupt(
                "encrypted replication plaintext frame has an invalid length",
            ));
        }
        self.sealer
            .seal_next_in_place(&mut self.buffer)
            .map_err(crypto_error)?;
        self.file.write_all(&self.buffer).map_err(io_error)?;
        self.physical_bytes = self
            .physical_bytes
            .checked_add(self.buffer.len() as u64)
            .ok_or_else(|| limit("encrypted replication physical bytes overflow"))?;
        self.data_frames = self
            .data_frames
            .checked_add(1)
            .ok_or_else(|| limit("encrypted replication frame count overflows"))?;
        self.buffer.zeroize();
        self.buffer.clear();
        Ok(())
    }

    fn verify_readback(
        &mut self,
        logical_digest: [u8; 32],
        terminal_offset: u64,
        terminal_digest: [u8; 32],
    ) -> Result<[u8; 32]> {
        let observed = self.file.seek(SeekFrom::End(0)).map_err(io_error)?;
        if observed != self.physical_bytes {
            return Err(corrupt(
                "encrypted replication physical length changed before readback",
            ));
        }
        self.file.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let mut physical_hasher = blake3::Hasher::new();
        let prefix_bytes = PREFIX_BYTES
            .checked_add(self.header.len())
            .ok_or_else(|| limit("encrypted replication prefix length overflows"))?;
        self.read_exact_hashed(prefix_bytes, &mut physical_hasher)?;
        if self.buffer[..8] != *MAGIC
            || self.buffer[8..10] != VERSION.to_le_bytes()
            || self.buffer[10..14] != (self.header.len() as u32).to_le_bytes()
            || self.buffer[14..] != self.header
        {
            return Err(corrupt("encrypted replication header readback differs"));
        }
        let mut logical_hasher = blake3::Hasher::new();
        for index in 0..self.data_frames {
            let plaintext_bytes =
                frame_plaintext_bytes(self.logical_bytes, index, self.data_frames)?;
            let sealed_bytes = plaintext_bytes
                .checked_add(SEALED_FRAME_OVERHEAD_BYTES)
                .ok_or_else(|| limit("encrypted replication frame length overflows"))?;
            self.read_exact_hashed(sealed_bytes, &mut physical_hasher)?;
            self.readback
                .open_frame_in_place(index, &mut self.buffer)
                .map_err(crypto_error)?;
            if self.buffer.len() != plaintext_bytes {
                return Err(corrupt(
                    "encrypted replication frame readback length differs",
                ));
            }
            logical_hasher.update(&self.buffer);
        }
        if self.file.stream_position().map_err(io_error)? != terminal_offset {
            return Err(corrupt("encrypted replication terminal offset differs"));
        }
        self.read_exact_hashed(
            TERMINAL_BYTES + SEALED_FRAME_OVERHEAD_BYTES,
            &mut physical_hasher,
        )?;
        if *blake3::hash(&self.buffer).as_bytes() != terminal_digest {
            return Err(corrupt(
                "encrypted replication terminal readback digest differs",
            ));
        }
        self.readback
            .open_frame_in_place(self.data_frames, &mut self.buffer)
            .map_err(crypto_error)?;
        validate_terminal(
            &self.buffer,
            self.logical_bytes,
            self.data_frames,
            logical_digest,
        )?;
        if logical_hasher.finalize().as_bytes() != &logical_digest
            || self.file.stream_position().map_err(io_error)? != self.physical_bytes
        {
            return Err(corrupt(
                "encrypted replication logical or physical readback differs",
            ));
        }
        self.buffer.zeroize();
        self.buffer.clear();
        Ok(*physical_hasher.finalize().as_bytes())
    }

    fn read_exact_hashed(&mut self, bytes: usize, hasher: &mut blake3::Hasher) -> Result<()> {
        self.buffer.zeroize();
        self.buffer.clear();
        self.buffer.resize(bytes, 0);
        self.file.read_exact(&mut self.buffer).map_err(io_error)?;
        hasher.update(&self.buffer);
        Ok(())
    }
}

impl<F: Read + Seek> FramedObjectReader<F> {
    pub(crate) fn open(
        mut file: F,
        provider: &dyn KeyProvider,
        expected_key_id: &str,
        expected_identity: ObjectIdentity,
        binding: FramedObjectBinding,
        maximum_logical_bytes: u64,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        let binding = binding.validate(maximum_logical_bytes)?;
        let reservation = memory.reserve(FRAMED_OBJECT_MEMORY_HARD_BYTES)?;
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(MAX_FRAME_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES)
            .map_err(|_| allocation("encrypted replication frame buffer allocation failed"))?;
        if buffer.capacity() > MAX_FRAME_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES {
            return Err(allocation(
                "encrypted replication frame buffer exceeded its admitted capacity",
            ));
        }
        let mut buffer = Zeroizing::new(buffer);
        let observed = file.seek(SeekFrom::End(0)).map_err(io_error)?;
        if observed != binding.physical_bytes {
            return Err(corrupt(
                "encrypted replication object length differs from trusted binding",
            ));
        }
        file.seek(SeekFrom::Start(0)).map_err(io_error)?;
        buffer.resize(PREFIX_BYTES, 0);
        file.read_exact(&mut buffer).map_err(io_error)?;
        if buffer[..8] != *MAGIC || buffer[8..10] != VERSION.to_le_bytes() {
            return Err(corrupt("encrypted replication object prefix is invalid"));
        }
        let header_bytes = u32::from_le_bytes([buffer[10], buffer[11], buffer[12], buffer[13]]);
        if header_bytes != binding.header_bytes
            || header_bytes < MIN_HEADER_BYTES
            || header_bytes as usize > MAX_HEADER_BYTES
        {
            return Err(corrupt(
                "encrypted replication header length differs from trusted binding",
            ));
        }
        buffer.resize(header_bytes as usize, 0);
        file.read_exact(&mut buffer).map_err(io_error)?;
        if *blake3::hash(&buffer).as_bytes() != binding.header_digest {
            return Err(corrupt(
                "encrypted replication header digest differs from trusted binding",
            ));
        }
        let mut header = Vec::new();
        header
            .try_reserve_exact(buffer.len())
            .map_err(|_| allocation("encrypted replication header allocation failed"))?;
        header.extend_from_slice(&buffer);

        file.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let mut physical_hasher = blake3::Hasher::new();
        let mut remaining = binding.physical_bytes;
        while remaining > 0 {
            let count = usize::try_from(
                remaining.min((MAX_FRAME_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64),
            )
            .map_err(|_| limit("encrypted replication readback exceeds address space"))?;
            buffer.zeroize();
            buffer.clear();
            buffer.resize(count, 0);
            file.read_exact(&mut buffer).map_err(io_error)?;
            physical_hasher.update(&buffer);
            remaining -= count as u64;
        }
        if physical_hasher.finalize().as_bytes() != &binding.physical_digest {
            return Err(corrupt(
                "encrypted replication physical digest differs from trusted binding",
            ));
        }
        let opener = new_opener_for(provider, expected_key_id, expected_identity, &header)
            .map_err(key_error)?;
        header.zeroize();
        let data_start = (PREFIX_BYTES as u64)
            .checked_add(u64::from(binding.header_bytes))
            .ok_or_else(|| limit("encrypted replication data offset overflows"))?;
        let mut reader = Self {
            file,
            opener,
            binding,
            data_start,
            buffer,
            _memory: reservation,
        };
        reader.authenticate_terminal()?;
        Ok(reader)
    }

    pub(crate) const fn len(&self) -> u64 {
        self.binding.logical_bytes
    }

    pub(crate) fn read_exact_at(&mut self, offset: u64, output: &mut [u8]) -> Result<()> {
        let result = self.read_exact_at_inner(offset, output);
        if result.is_err() {
            output.fill(0);
        }
        result
    }

    fn read_exact_at_inner(&mut self, offset: u64, mut output: &mut [u8]) -> Result<()> {
        let length = u64::try_from(output.len())
            .map_err(|_| limit("encrypted replication read exceeds address space"))?;
        if offset
            .checked_add(length)
            .is_none_or(|end| end > self.binding.logical_bytes)
        {
            return Err(limit(
                "encrypted replication read exceeds logical object length",
            ));
        }
        let mut position = offset;
        while !output.is_empty() {
            let index = u32::try_from(position / MAX_FRAME_PLAINTEXT_BYTES as u64)
                .map_err(|_| limit("encrypted replication read frame exceeds u32"))?;
            if index >= self.binding.data_frames {
                return Err(corrupt(
                    "encrypted replication read frame exceeds authenticated coverage",
                ));
            }
            let within = usize::try_from(position % MAX_FRAME_PLAINTEXT_BYTES as u64)
                .map_err(|_| limit("encrypted replication frame offset exceeds address space"))?;
            let plaintext_bytes =
                frame_plaintext_bytes(self.binding.logical_bytes, index, self.binding.data_frames)?;
            let count = output.len().min(plaintext_bytes.saturating_sub(within));
            if count == 0 {
                return Err(corrupt(
                    "encrypted replication read has invalid frame coverage",
                ));
            }
            self.read_data_frame(index, plaintext_bytes)?;
            let (head, tail) = output.split_at_mut(count);
            head.copy_from_slice(&self.buffer[within..within + count]);
            output = tail;
            position = position
                .checked_add(count as u64)
                .ok_or_else(|| limit("encrypted replication read position overflows"))?;
        }
        Ok(())
    }

    fn read_data_frame(&mut self, index: u32, plaintext_bytes: usize) -> Result<()> {
        let stride = (MAX_FRAME_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64;
        let offset = self
            .data_start
            .checked_add(
                u64::from(index)
                    .checked_mul(stride)
                    .ok_or_else(|| limit("encrypted replication frame offset overflows"))?,
            )
            .ok_or_else(|| limit("encrypted replication frame offset overflows"))?;
        let sealed_bytes = plaintext_bytes
            .checked_add(SEALED_FRAME_OVERHEAD_BYTES)
            .ok_or_else(|| limit("encrypted replication frame length overflows"))?;
        self.buffer.zeroize();
        self.buffer.clear();
        self.buffer.resize(sealed_bytes, 0);
        self.file.seek(SeekFrom::Start(offset)).map_err(io_error)?;
        self.file.read_exact(&mut self.buffer).map_err(io_error)?;
        self.opener
            .open_frame_in_place(index, &mut self.buffer)
            .map_err(crypto_error)?;
        if self.buffer.len() != plaintext_bytes {
            return Err(corrupt("encrypted replication data frame length differs"));
        }
        Ok(())
    }

    fn authenticate_terminal(&mut self) -> Result<()> {
        let terminal_offset = self
            .binding
            .physical_bytes
            .checked_sub((TERMINAL_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64)
            .ok_or_else(|| corrupt("encrypted replication terminal offset underflows"))?;
        self.buffer.zeroize();
        self.buffer.clear();
        self.buffer
            .resize(TERMINAL_BYTES + SEALED_FRAME_OVERHEAD_BYTES, 0);
        self.file
            .seek(SeekFrom::Start(terminal_offset))
            .map_err(io_error)?;
        self.file.read_exact(&mut self.buffer).map_err(io_error)?;
        if *blake3::hash(&self.buffer).as_bytes() != self.binding.terminal_digest {
            return Err(corrupt(
                "encrypted replication terminal digest differs from trusted binding",
            ));
        }
        self.opener
            .open_frame_in_place(self.binding.data_frames, &mut self.buffer)
            .map_err(crypto_error)?;
        validate_terminal(
            &self.buffer,
            self.binding.logical_bytes,
            self.binding.data_frames,
            self.binding.logical_digest,
        )?;
        self.buffer.zeroize();
        self.buffer.clear();
        Ok(())
    }
}

/// Authenticate a fixed-root framed object whose physical binding cannot be
/// supplied by a parent. Identity and key policy still come from deployment
/// state before KMS; the terminal authenticates exact logical coverage.
pub(crate) fn open_fixed_object<F: Read + Seek>(
    mut file: F,
    provider: &dyn KeyProvider,
    allowed_key_ids: &[&str],
    maximum_allowed_key_ids: usize,
    expected_identity: ObjectIdentity,
    maximum_logical_bytes: u64,
    memory: &SharedMemoryBudget,
) -> Result<OpenedFixedObject> {
    if allowed_key_ids.is_empty()
        || maximum_allowed_key_ids == 0
        || maximum_allowed_key_ids > MAX_FIXED_KEY_IDS
        || allowed_key_ids.len() > maximum_allowed_key_ids
        || allowed_key_ids.iter().any(|key| {
            key.is_empty()
                || key.len() > MAX_KEY_ID_BYTES
                || !key.bytes().all(|byte| byte.is_ascii_graphic())
        })
        || allowed_key_ids
            .iter()
            .enumerate()
            .any(|(index, key)| allowed_key_ids[..index].contains(key))
    {
        return Err(corrupt(
            "encrypted replication fixed object key policy is invalid",
        ));
    }
    let maximum_physical = maximum_physical_bytes(maximum_logical_bytes)?;
    let observed = file.seek(SeekFrom::End(0)).map_err(io_error)?;
    if observed == 0 || observed > maximum_physical {
        return Err(corrupt(
            "encrypted replication fixed object length exceeds its limit",
        ));
    }
    let output_capacity_u64 = observed.min(maximum_logical_bytes);
    let output_capacity = usize::try_from(output_capacity_u64)
        .map_err(|_| limit("encrypted replication fixed object exceeds address space"))?;
    let memory_bytes = output_capacity
        .checked_add(MAX_FRAME_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES)
        .and_then(|bytes| bytes.checked_add(2 * MAX_HEADER_BYTES + MEMORY_ENVELOPE_BYTES))
        .ok_or_else(|| limit("encrypted replication fixed object memory overflows"))?;
    let reservation = memory.reserve(memory_bytes)?;
    file.seek(SeekFrom::Start(0)).map_err(io_error)?;
    let mut prefix = [0_u8; PREFIX_BYTES];
    file.read_exact(&mut prefix).map_err(io_error)?;
    if prefix[..8] != *MAGIC || prefix[8..10] != VERSION.to_le_bytes() {
        return Err(corrupt(
            "encrypted replication fixed object prefix is invalid",
        ));
    }
    let header_bytes = u32::from_le_bytes(prefix[10..14].try_into().expect("fixed prefix"));
    if header_bytes < MIN_HEADER_BYTES || header_bytes as usize > MAX_HEADER_BYTES {
        return Err(corrupt(
            "encrypted replication fixed object header length is invalid",
        ));
    }
    let minimum = (PREFIX_BYTES as u64)
        .checked_add(u64::from(header_bytes))
        .and_then(|bytes| bytes.checked_add((TERMINAL_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64))
        .ok_or_else(|| limit("encrypted replication fixed object length overflows"))?;
    if observed < minimum {
        return Err(corrupt("encrypted replication fixed object is incomplete"));
    }
    let mut header = Vec::new();
    header
        .try_reserve_exact(header_bytes as usize)
        .map_err(|_| allocation("encrypted replication fixed header allocation failed"))?;
    if header.capacity() > header_bytes as usize {
        return Err(allocation(
            "encrypted replication fixed header exceeded its admission",
        ));
    }
    header.resize(header_bytes as usize, 0);
    file.read_exact(&mut header).map_err(io_error)?;
    let parsed = Header::decode_for(&header, expected_identity).map_err(crypto_error)?;
    if !allowed_key_ids.contains(&parsed.key_id()) {
        return Err(corrupt(
            "encrypted replication fixed object key differs from trusted policy",
        ));
    }
    let key_id = parsed.key_id().to_owned();
    let opener =
        new_opener_for(provider, &key_id, expected_identity, &header).map_err(key_error)?;
    let header_digest = *blake3::hash(&header).as_bytes();
    let mut physical_hasher = blake3::Hasher::new();
    physical_hasher.update(&prefix);
    physical_hasher.update(&header);
    header.zeroize();

    let mut frame = Zeroizing::new(Vec::new());
    frame
        .try_reserve_exact(MAX_FRAME_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES)
        .map_err(|_| allocation("encrypted replication fixed frame allocation failed"))?;
    if frame.capacity() > MAX_FRAME_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES {
        return Err(allocation(
            "encrypted replication fixed frame exceeded its admission",
        ));
    }
    let mut plaintext = Zeroizing::new(Vec::new());
    plaintext
        .try_reserve_exact(output_capacity)
        .map_err(|_| allocation("encrypted replication fixed payload allocation failed"))?;
    if plaintext.capacity() > output_capacity {
        return Err(allocation(
            "encrypted replication fixed payload exceeded its admission",
        ));
    }
    let mut consumed = minimum - (TERMINAL_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64;
    let mut expected_index = 0_u32;
    let mut data_frames = 0_u32;
    let mut previous_data_bytes = None;
    let mut terminal_digest = [0_u8; 32];
    let mut terminal_seen = false;
    while consumed < observed {
        let mut frame_header = [0_u8; 8];
        file.read_exact(&mut frame_header).map_err(io_error)?;
        let index = u32::from_le_bytes(frame_header[..4].try_into().expect("fixed frame header"));
        let ciphertext_bytes =
            u32::from_le_bytes(frame_header[4..8].try_into().expect("fixed frame header")) as usize;
        if index != expected_index
            || !(16..=MAX_FRAME_PLAINTEXT_BYTES + 16).contains(&ciphertext_bytes)
        {
            return Err(corrupt(
                "encrypted replication fixed object frame header is invalid",
            ));
        }
        let sealed_bytes = ciphertext_bytes
            .checked_add(8)
            .ok_or_else(|| limit("encrypted replication fixed frame length overflows"))?;
        let next = consumed
            .checked_add(sealed_bytes as u64)
            .ok_or_else(|| limit("encrypted replication fixed frame position overflows"))?;
        if next > observed {
            return Err(corrupt(
                "encrypted replication fixed object frame is incomplete",
            ));
        }
        frame.zeroize();
        frame.clear();
        frame.extend_from_slice(&frame_header);
        frame.resize(sealed_bytes, 0);
        file.read_exact(&mut frame[8..]).map_err(io_error)?;
        physical_hasher.update(&frame);
        let sealed_digest = *blake3::hash(&frame).as_bytes();
        opener
            .open_frame_in_place(expected_index, &mut frame)
            .map_err(crypto_error)?;
        if next == observed {
            validate_terminal(
                &frame,
                plaintext.len() as u64,
                data_frames,
                *blake3::hash(&plaintext).as_bytes(),
            )?;
            terminal_digest = sealed_digest;
            terminal_seen = true;
        } else {
            if frame.is_empty()
                || frame.len() > MAX_FRAME_PLAINTEXT_BYTES
                || previous_data_bytes.is_some_and(|bytes| bytes != MAX_FRAME_PLAINTEXT_BYTES)
                || plaintext
                    .len()
                    .checked_add(frame.len())
                    .is_none_or(|bytes| bytes > output_capacity)
            {
                return Err(corrupt(
                    "encrypted replication fixed object data coverage is invalid",
                ));
            }
            plaintext.extend_from_slice(&frame);
            previous_data_bytes = Some(frame.len());
            data_frames = data_frames
                .checked_add(1)
                .ok_or_else(|| limit("encrypted replication fixed frame count overflows"))?;
            expected_index = expected_index
                .checked_add(1)
                .ok_or_else(|| limit("encrypted replication fixed frame ordinal overflows"))?;
        }
        consumed = next;
    }
    if !terminal_seen || consumed != observed {
        return Err(corrupt(
            "encrypted replication fixed object lacks an authenticated terminal",
        ));
    }
    let mut extra = [0_u8; 1];
    if file.read(&mut extra).map_err(io_error)? != 0 {
        return Err(corrupt(
            "encrypted replication fixed object grew while being read",
        ));
    }
    frame.zeroize();
    let logical_digest = *blake3::hash(&plaintext).as_bytes();
    let binding = FramedObjectBinding {
        logical_bytes: plaintext.len() as u64,
        logical_digest,
        physical_bytes: observed,
        physical_digest: *physical_hasher.finalize().as_bytes(),
        header_bytes,
        header_digest,
        terminal_digest,
        data_frames,
    }
    .validate(maximum_logical_bytes)?;
    Ok(OpenedFixedObject {
        plaintext,
        binding,
        key_id,
        _memory: reservation,
    })
}

fn frame_plaintext_bytes(logical: u64, index: u32, frames: u32) -> Result<usize> {
    if frames == 0 || index >= frames {
        return Err(corrupt("encrypted replication frame ordinal is invalid"));
    }
    if index + 1 < frames {
        return Ok(MAX_FRAME_PLAINTEXT_BYTES);
    }
    let preceding = u64::from(frames - 1)
        .checked_mul(MAX_FRAME_PLAINTEXT_BYTES as u64)
        .ok_or_else(|| limit("encrypted replication frame position overflows"))?;
    usize::try_from(
        logical
            .checked_sub(preceding)
            .ok_or_else(|| corrupt("encrypted replication final frame length underflows"))?,
    )
    .map_err(|_| limit("encrypted replication final frame exceeds address space"))
}

fn terminal_bytes(logical: u64, frames: u32, digest: [u8; 32]) -> [u8; TERMINAL_BYTES] {
    let mut terminal = [0_u8; TERMINAL_BYTES];
    terminal[..8].copy_from_slice(TERMINAL_MAGIC);
    terminal[8..10].copy_from_slice(&VERSION.to_le_bytes());
    terminal[12..20].copy_from_slice(&logical.to_le_bytes());
    terminal[20..24].copy_from_slice(&frames.to_le_bytes());
    terminal[24..].copy_from_slice(&digest);
    terminal
}

fn validate_terminal(terminal: &[u8], logical: u64, frames: u32, digest: [u8; 32]) -> Result<()> {
    if terminal.len() != TERMINAL_BYTES
        || terminal[..8] != *TERMINAL_MAGIC
        || terminal[8..10] != VERSION.to_le_bytes()
        || terminal[10..12] != [0, 0]
        || terminal[12..20] != logical.to_le_bytes()
        || terminal[20..24] != frames.to_le_bytes()
        || terminal[24..] != digest
    {
        return Err(corrupt("encrypted replication terminal binding differs"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cognivium_envelope_crypto::{
        GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError, ObjectKind,
    };
    use zeroize::Zeroizing;

    use super::*;

    const KEY_ID: &str = "arn:aws:kms:local:key/replication-framed-test";

    struct Provider {
        identity: ObjectIdentity,
        generate_calls: AtomicUsize,
        decrypt_calls: AtomicUsize,
    }

    impl KeyProvider for Provider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(context, &self.identity.kms_context());
            self.generate_calls.fetch_add(1, Ordering::Relaxed);
            GeneratedDataKey::new(KEY_ID.into(), vec![7; 32], Zeroizing::new([19; 32]))
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            encrypted_data_key: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(encrypted_data_key, [7; 32]);
            assert_eq!(context, &self.identity.kms_context());
            self.decrypt_calls.fetch_add(1, Ordering::Relaxed);
            Ok(Zeroizing::new([19; 32]))
        }
    }

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            database_id: [1; 16],
            security_domain: [2; 16],
            object_id: [3; 16],
            generation: 7,
            kind: ObjectKind::Replication,
        }
    }

    fn fixed_identity() -> ObjectIdentity {
        ObjectIdentity {
            database_id: [1; 16],
            security_domain: [2; 16],
            object_id: [4; 16],
            generation: 1,
            kind: ObjectKind::Control,
        }
    }

    fn fixed_open_memory_bytes(maximum_logical_bytes: usize) -> usize {
        maximum_logical_bytes
            + MAX_FRAME_PLAINTEXT_BYTES
            + SEALED_FRAME_OVERHEAD_BYTES
            + 2 * MAX_HEADER_BYTES
            + MEMORY_ENVELOPE_BYTES
    }

    #[test]
    fn fixed_root_open_authenticates_exact_plaintext_binding_and_key() {
        for length in [0, 7, MAX_FRAME_PLAINTEXT_BYTES + 31] {
            let provider = Provider {
                identity: fixed_identity(),
                generate_calls: AtomicUsize::new(0),
                decrypt_calls: AtomicUsize::new(0),
            };
            let writer_memory = SharedMemoryBudget::new(FRAMED_OBJECT_MEMORY_HARD_BYTES);
            let plaintext = vec![0x6b; length];
            let mut writer = FramedObjectWriter::new(
                Cursor::new(Vec::new()),
                &provider,
                KEY_ID,
                fixed_identity(),
                length as u64,
                &writer_memory,
            )
            .unwrap();
            writer.write(&plaintext).unwrap();
            let (file, binding) = writer.finish(|_| Ok(())).unwrap();
            let physical = file.into_inner();
            assert_eq!(writer_memory.usage().used, 0);

            let open_memory = SharedMemoryBudget::new(fixed_open_memory_bytes(length));
            let opened = open_fixed_object(
                Cursor::new(physical),
                &provider,
                &[KEY_ID],
                17,
                fixed_identity(),
                length as u64,
                &open_memory,
            )
            .unwrap();
            assert_eq!(opened.plaintext(), plaintext);
            assert_eq!(opened.binding(), binding);
            assert_eq!(opened.key_id(), KEY_ID);
            assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 1);
            assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 1);
            assert_eq!(open_memory.usage().used, fixed_open_memory_bytes(length));
            drop(opened);
            assert_eq!(open_memory.usage().used, 0);
        }
    }

    #[test]
    fn fixed_root_rejects_policy_identity_memory_and_terminal_failures() {
        let provider = Provider {
            identity: fixed_identity(),
            generate_calls: AtomicUsize::new(0),
            decrypt_calls: AtomicUsize::new(0),
        };
        let writer_memory = SharedMemoryBudget::new(FRAMED_OBJECT_MEMORY_HARD_BYTES);
        let mut writer = FramedObjectWriter::new(
            Cursor::new(Vec::new()),
            &provider,
            KEY_ID,
            fixed_identity(),
            7,
            &writer_memory,
        )
        .unwrap();
        writer.write(b"private").unwrap();
        let (file, _) = writer.finish(|_| Ok(())).unwrap();
        let physical = file.into_inner();
        let required = fixed_open_memory_bytes(7);

        for invalid_policy in [
            Vec::new(),
            vec![KEY_ID, KEY_ID],
            vec!["arn:aws:kms:local:key/not-authorized"],
        ] {
            let memory = SharedMemoryBudget::new(required);
            assert_eq!(
                open_fixed_object(
                    Cursor::new(physical.clone()),
                    &provider,
                    &invalid_policy,
                    17,
                    fixed_identity(),
                    7,
                    &memory,
                )
                .unwrap_err()
                .code,
                "REPLICATION_ENCRYPTED_CORRUPT"
            );
            assert_eq!(memory.usage().used, 0);
            assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);
        }

        let memory = SharedMemoryBudget::new(required);
        assert_eq!(
            open_fixed_object(
                Cursor::new(physical.clone()),
                &provider,
                &[KEY_ID],
                MAX_FIXED_KEY_IDS + 1,
                fixed_identity(),
                7,
                &memory,
            )
            .unwrap_err()
            .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        assert_eq!(memory.usage().used, 0);
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);

        let mut wrong_identity = fixed_identity();
        wrong_identity.object_id = [9; 16];
        let memory = SharedMemoryBudget::new(required);
        assert_eq!(
            open_fixed_object(
                Cursor::new(physical.clone()),
                &provider,
                &[KEY_ID],
                17,
                wrong_identity,
                7,
                &memory,
            )
            .unwrap_err()
            .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        assert_eq!(memory.usage().used, 0);
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);

        let short_memory = SharedMemoryBudget::new(required - 1);
        assert_eq!(
            open_fixed_object(
                Cursor::new(physical.clone()),
                &provider,
                &[KEY_ID],
                17,
                fixed_identity(),
                7,
                &short_memory,
            )
            .unwrap_err()
            .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);

        let mut corrupt_terminal = physical;
        *corrupt_terminal.last_mut().unwrap() ^= 0x80;
        let memory = SharedMemoryBudget::new(required);
        assert_eq!(
            open_fixed_object(
                Cursor::new(corrupt_terminal),
                &provider,
                &[KEY_ID],
                17,
                fixed_identity(),
                7,
                &memory,
            )
            .unwrap_err()
            .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        assert_eq!(memory.usage().used, 0);
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn exact_frame_boundaries_publish_ciphertext_and_authenticated_readback() {
        for length in [
            0,
            1,
            MAX_FRAME_PLAINTEXT_BYTES - 1,
            MAX_FRAME_PLAINTEXT_BYTES,
            MAX_FRAME_PLAINTEXT_BYTES + 1,
            2 * MAX_FRAME_PLAINTEXT_BYTES + 31,
        ] {
            let provider = Provider {
                identity: identity(),
                generate_calls: AtomicUsize::new(0),
                decrypt_calls: AtomicUsize::new(0),
            };
            let memory = SharedMemoryBudget::new(FRAMED_OBJECT_MEMORY_HARD_BYTES);
            let plaintext = vec![0x5a; length];
            let mut writer = FramedObjectWriter::new(
                Cursor::new(Vec::new()),
                &provider,
                KEY_ID,
                identity(),
                length as u64,
                &memory,
            )
            .unwrap();
            for chunk in plaintext.chunks(71_111) {
                writer.write(chunk).unwrap();
            }
            let (file, binding) = writer.finish(|_| Ok(())).unwrap();
            let physical = file.into_inner();
            assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 1);
            assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);
            assert_eq!(binding.logical_bytes, length as u64);
            assert_eq!(binding.logical_digest, *blake3::hash(&plaintext).as_bytes());
            assert_eq!(binding.physical_bytes, physical.len() as u64);
            assert_eq!(binding.physical_digest, *blake3::hash(&physical).as_bytes());
            assert_eq!(
                binding.data_frames,
                u32::try_from(length.div_ceil(MAX_FRAME_PLAINTEXT_BYTES)).unwrap()
            );
            assert_eq!(
                exact_physical_bytes(length as u64, binding.header_bytes).unwrap(),
                binding.physical_bytes
            );
            if length >= 32 {
                assert!(!physical.windows(32).any(|window| window == [0x5a; 32]));
            }
            assert_eq!(memory.usage().used, 0);
        }
    }

    #[test]
    fn memory_and_logical_limits_reject_before_kms_or_extra_bytes() {
        let provider = Provider {
            identity: identity(),
            generate_calls: AtomicUsize::new(0),
            decrypt_calls: AtomicUsize::new(0),
        };
        let short = SharedMemoryBudget::new(FRAMED_OBJECT_MEMORY_HARD_BYTES - 1);
        assert_eq!(
            FramedObjectWriter::new(
                Cursor::new(Vec::new()),
                &provider,
                KEY_ID,
                identity(),
                1,
                &short,
            )
            .unwrap_err()
            .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);

        let memory = SharedMemoryBudget::new(FRAMED_OBJECT_MEMORY_HARD_BYTES);
        let mut writer = FramedObjectWriter::new(
            Cursor::new(Vec::new()),
            &provider,
            KEY_ID,
            identity(),
            3,
            &memory,
        )
        .unwrap();
        writer.write(b"abc").unwrap();
        assert_eq!(
            writer.write(b"d").unwrap_err().code,
            "REPLICATION_ENCRYPTED_LIMIT"
        );
        let (_, binding) = writer.finish(|_| Ok(())).unwrap();
        assert_eq!(binding.logical_bytes, 3);
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn authenticated_random_read_zeros_the_whole_output_after_a_late_frame_failure() {
        let provider = Provider {
            identity: identity(),
            generate_calls: AtomicUsize::new(0),
            decrypt_calls: AtomicUsize::new(0),
        };
        let length = MAX_FRAME_PLAINTEXT_BYTES + 64;
        let memory = SharedMemoryBudget::new(FRAMED_OBJECT_MEMORY_HARD_BYTES);
        let mut writer = FramedObjectWriter::new(
            Cursor::new(Vec::new()),
            &provider,
            KEY_ID,
            identity(),
            length as u64,
            &memory,
        )
        .unwrap();
        writer.write(&vec![0x4d; length]).unwrap();
        let (file, mut binding) = writer.finish(|_| Ok(())).unwrap();
        let mut physical = file.into_inner();
        let second_frame = PREFIX_BYTES
            + binding.header_bytes as usize
            + MAX_FRAME_PLAINTEXT_BYTES
            + SEALED_FRAME_OVERHEAD_BYTES;
        physical[second_frame + 7] ^= 0x80;
        binding.physical_digest = *blake3::hash(&physical).as_bytes();

        let mut reader = FramedObjectReader::open(
            Cursor::new(physical),
            &provider,
            KEY_ID,
            identity(),
            binding,
            length as u64,
            &memory,
        )
        .unwrap();
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 1);
        let mut output = [0xaa; 32];
        assert_eq!(
            reader
                .read_exact_at((MAX_FRAME_PLAINTEXT_BYTES - 16) as u64, &mut output)
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        assert_eq!(output, [0; 32]);
        drop(reader);
        assert_eq!(memory.usage().used, 0);
    }

    struct FailingDecryptProvider {
        error: Option<KeyProviderError>,
        key: [u8; 32],
        calls: AtomicUsize,
    }

    impl KeyProvider for FailingDecryptProvider {
        fn generate_data_key(
            &self,
            _: &str,
            _: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            panic!("reader provider must not generate a key")
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            encrypted_data_key: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(encrypted_data_key, [7; 32]);
            assert_eq!(context, &identity().kms_context());
            self.calls.fetch_add(1, Ordering::Relaxed);
            match self.error {
                Some(error) => Err(error),
                None => Ok(Zeroizing::new(self.key)),
            }
        }
    }

    #[test]
    fn kms_open_failures_are_sanitized_classified_and_release_memory() {
        let writer_provider = Provider {
            identity: identity(),
            generate_calls: AtomicUsize::new(0),
            decrypt_calls: AtomicUsize::new(0),
        };
        let memory = SharedMemoryBudget::new(FRAMED_OBJECT_MEMORY_HARD_BYTES);
        let mut writer = FramedObjectWriter::new(
            Cursor::new(Vec::new()),
            &writer_provider,
            KEY_ID,
            identity(),
            7,
            &memory,
        )
        .unwrap();
        writer.write(b"private").unwrap();
        let (file, binding) = writer.finish(|_| Ok(())).unwrap();
        let physical = file.into_inner();
        assert_eq!(memory.usage().used, 0);

        for (provider_error, code, retryable) in [
            (
                KeyProviderError::Unavailable,
                "REPLICATION_ENCRYPTION_RETRY",
                true,
            ),
            (
                KeyProviderError::AccessDenied,
                "REPLICATION_KEY_DENIED",
                false,
            ),
            (
                KeyProviderError::InvalidResponse,
                "REPLICATION_ENCRYPTED_CORRUPT",
                false,
            ),
        ] {
            let provider = FailingDecryptProvider {
                error: Some(provider_error),
                key: [19; 32],
                calls: AtomicUsize::new(0),
            };
            let error = FramedObjectReader::open(
                Cursor::new(physical.clone()),
                &provider,
                KEY_ID,
                identity(),
                binding,
                7,
                &memory,
            )
            .unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(error.retryable, retryable);
            assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
            assert_eq!(memory.usage().used, 0);
        }

        let wrong_key = FailingDecryptProvider {
            error: None,
            key: [99; 32],
            calls: AtomicUsize::new(0),
        };
        assert_eq!(
            FramedObjectReader::open(
                Cursor::new(physical),
                &wrong_key,
                KEY_ID,
                identity(),
                binding,
                7,
                &memory,
            )
            .unwrap_err()
            .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        assert_eq!(wrong_key.calls.load(Ordering::Relaxed), 1);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn length_append_and_physical_digest_corruption_reject_before_kms() {
        let writer_provider = Provider {
            identity: identity(),
            generate_calls: AtomicUsize::new(0),
            decrypt_calls: AtomicUsize::new(0),
        };
        let memory = SharedMemoryBudget::new(FRAMED_OBJECT_MEMORY_HARD_BYTES);
        let mut writer = FramedObjectWriter::new(
            Cursor::new(Vec::new()),
            &writer_provider,
            KEY_ID,
            identity(),
            7,
            &memory,
        )
        .unwrap();
        writer.write(b"private").unwrap();
        let (file, binding) = writer.finish(|_| Ok(())).unwrap();
        let physical = file.into_inner();

        let mut truncated = physical.clone();
        truncated.pop();
        let mut appended = physical.clone();
        appended.push(0);
        let mut changed = physical;
        changed[PREFIX_BYTES + binding.header_bytes as usize] ^= 0x80;
        for bytes in [truncated, appended, changed] {
            let provider = FailingDecryptProvider {
                error: None,
                key: [19; 32],
                calls: AtomicUsize::new(0),
            };
            assert_eq!(
                FramedObjectReader::open(
                    Cursor::new(bytes),
                    &provider,
                    KEY_ID,
                    identity(),
                    binding,
                    7,
                    &memory,
                )
                .unwrap_err()
                .code,
                "REPLICATION_ENCRYPTED_CORRUPT"
            );
            assert_eq!(provider.calls.load(Ordering::Relaxed), 0);
            assert_eq!(memory.usage().used, 0);
        }
    }

    #[test]
    fn binding_rejects_each_missing_or_inconsistent_field() {
        let digest = [7; 32];
        let header_bytes = MIN_HEADER_BYTES;
        let valid = FramedObjectBinding {
            logical_bytes: 1,
            logical_digest: digest,
            physical_bytes: exact_physical_bytes(1, header_bytes).unwrap(),
            physical_digest: digest,
            header_bytes,
            header_digest: digest,
            terminal_digest: digest,
            data_frames: 1,
        };
        assert_eq!(valid.validate(1).unwrap(), valid);
        for invalid in [
            FramedObjectBinding {
                logical_digest: [0; 32],
                ..valid
            },
            FramedObjectBinding {
                physical_bytes: valid.physical_bytes + 1,
                ..valid
            },
            FramedObjectBinding {
                header_bytes: MIN_HEADER_BYTES - 1,
                ..valid
            },
            FramedObjectBinding {
                data_frames: 0,
                ..valid
            },
        ] {
            assert_eq!(
                invalid.validate(1).unwrap_err().code,
                "REPLICATION_ENCRYPTED_CORRUPT"
            );
        }
    }
}
