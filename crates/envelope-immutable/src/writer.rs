use std::collections::VecDeque;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};

use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_envelope_crypto::{
    KeyProvider, ObjectIdentity, Opener, SEALED_FRAME_OVERHEAD_BYTES, Sealer,
    new_immutable_staging_pair_for,
};
use zeroize::Zeroizing;

use crate::{
    CHUNK_BYTES, END_BYTES, END_MAGIC, ImmutableBinding, MAGIC, VERSION, WRITER_MEMORY_BYTES,
    corrupt, digest_reader, key_error, layout, limit,
};

/// A seekable logical sink that writes only authenticated ciphertext to its
/// underlying file. Appends, rewrites inside the first 64 KiB, and rewrites
/// inside an explicitly bounded plaintext tail are accepted. The tail is
/// memory-accounted and zeroized; frames leave it only once they can no longer
/// be rewritten, so an already sealed frame is never encrypted twice.
pub struct EncryptedSink<F: Read + Write + Seek> {
    file: F,
    sealer: Sealer,
    readback: Opener,
    header_digest: [u8; 32],
    data_start: u64,
    prefix: Zeroizing<Vec<u8>>,
    tail: VecDeque<Zeroizing<Vec<u8>>>,
    body_frames: u32,
    logical_len: u64,
    position: u64,
    max_logical_bytes: u64,
    rewrite_lag_bytes: u64,
    _memory: MemoryReservation,
    failed: bool,
}

impl<F: Read + Write + Seek> std::fmt::Debug for EncryptedSink<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedSink")
            .field("logical_len", &self.logical_len)
            .field("body_frames", &self.body_frames)
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}

impl<F: Read + Write + Seek> EncryptedSink<F> {
    pub fn new(
        file: F,
        provider: &dyn KeyProvider,
        expected_key_id: &str,
        identity: ObjectIdentity,
        max_logical_bytes: u64,
        memory: &SharedMemoryBudget,
    ) -> io::Result<Self> {
        Self::new_with_rewrite_lag(
            file,
            provider,
            expected_key_id,
            identity,
            max_logical_bytes,
            0,
            memory,
        )
    }

    pub fn new_with_rewrite_lag(
        mut file: F,
        provider: &dyn KeyProvider,
        expected_key_id: &str,
        identity: ObjectIdentity,
        max_logical_bytes: u64,
        rewrite_lag_bytes: u64,
        memory: &SharedMemoryBudget,
    ) -> io::Result<Self> {
        if max_logical_bytes > (u64::from(u32::MAX) - 1) * CHUNK_BYTES as u64 {
            return Err(limit());
        }
        let effective_lag =
            rewrite_lag_bytes.min(max_logical_bytes.saturating_sub(CHUNK_BYTES as u64));
        let tail_frames = maximum_tail_frames(effective_lag)?;
        let reservation = memory
            .reserve(crate::maximum_writer_memory_bytes(
                max_logical_bytes,
                rewrite_lag_bytes,
            )?)
            .map_err(|_| {
                io::Error::new(
                    ErrorKind::WouldBlock,
                    "encrypted immutable memory budget exceeded",
                )
            })?;
        let mut prefix = Vec::new();
        prefix
            .try_reserve_exact(CHUNK_BYTES)
            .map_err(|_| allocation_failed())?;
        if prefix.capacity() > CHUNK_BYTES {
            return Err(allocation_failed());
        }
        let maximum_deque_slots = tail_frames.checked_next_power_of_two().ok_or_else(limit)?;
        let mut tail = VecDeque::new();
        tail.try_reserve_exact(tail_frames)
            .map_err(|_| allocation_failed())?;
        if tail.capacity() > maximum_deque_slots {
            return Err(allocation_failed());
        }
        if file.seek(SeekFrom::End(0))? != 0 {
            return Err(corrupt());
        }
        let (sealer, readback) =
            new_immutable_staging_pair_for(provider, expected_key_id, identity)
                .map_err(key_error)?;
        let header = sealer.header().encoded();
        let header_len = u32::try_from(header.len()).map_err(|_| limit())?;
        file.write_all(MAGIC)?;
        file.write_all(&VERSION.to_le_bytes())?;
        file.write_all(&header_len.to_le_bytes())?;
        file.write_all(header)?;
        let header_digest = *blake3::hash(header).as_bytes();
        Ok(Self {
            file,
            sealer,
            readback,
            header_digest,
            data_start: 14 + u64::from(header_len),
            prefix: Zeroizing::new(prefix),
            tail,
            body_frames: 0,
            logical_len: 0,
            position: 0,
            max_logical_bytes,
            rewrite_lag_bytes: effective_lag,
            _memory: reservation,
            failed: false,
        })
    }

    pub fn logical_len(&self) -> u64 {
        self.logical_len
    }

    fn append_inner(&mut self, mut input: &[u8]) -> io::Result<()> {
        while !input.is_empty() {
            if self.prefix.len() < CHUNK_BYTES {
                let count = input.len().min(CHUNK_BYTES - self.prefix.len());
                self.prefix.extend_from_slice(&input[..count]);
                input = &input[count..];
                self.logical_len += count as u64;
                self.position = self.logical_len;
                continue;
            }
            if self
                .tail
                .back()
                .is_none_or(|frame| frame.len() == CHUNK_BYTES)
            {
                let mut frame = Vec::new();
                frame
                    .try_reserve_exact(CHUNK_BYTES)
                    .map_err(|_| allocation_failed())?;
                if frame.capacity() > CHUNK_BYTES {
                    return Err(allocation_failed());
                }
                self.tail.push_back(Zeroizing::new(frame));
            }
            let target = self.tail.back_mut().expect("tail frame was inserted");
            let count = input.len().min(CHUNK_BYTES - target.len());
            target.extend_from_slice(&input[..count]);
            input = &input[count..];
            self.logical_len += count as u64;
            self.position = self.logical_len;
            self.seal_stable_frames()?;
        }
        Ok(())
    }

    fn seal_stable_frames(&mut self) -> io::Result<()> {
        let mutable_start = self.logical_len.saturating_sub(self.rewrite_lag_bytes);
        loop {
            if self
                .tail
                .front()
                .is_none_or(|frame| frame.len() != CHUNK_BYTES)
                || body_frame_logical_end(self.body_frames)? > mutable_start
            {
                break;
            }
            self.seal_front_frame()?;
        }
        Ok(())
    }

    fn seal_front_frame(&mut self) -> io::Result<()> {
        let tail = self.tail.pop_front().ok_or_else(corrupt)?;
        if tail.is_empty() || (tail.len() != CHUNK_BYTES && !self.tail.is_empty()) {
            return Err(corrupt());
        }
        let frame = self
            .sealer
            .seal_next(&tail)
            .map_err(|_| io::Error::other("encrypted immutable seal failed"))?;
        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&frame)?;
        self.body_frames = self.body_frames.checked_add(1).ok_or_else(limit)?;
        Ok(())
    }

    fn rewrite_tail(&mut self, mut position: u64, mut input: &[u8]) -> io::Result<()> {
        let tail_start = (CHUNK_BYTES as u64)
            .checked_mul(
                u64::from(self.body_frames)
                    .checked_add(1)
                    .ok_or_else(limit)?,
            )
            .ok_or_else(limit)?;
        if position < tail_start
            || self.logical_len.saturating_sub(position) > self.rewrite_lag_bytes
            || position
                .checked_add(input.len() as u64)
                .is_none_or(|end| end > self.logical_len)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "encrypted immutable overwrite rejected at {position} for {} bytes with logical length {}, retained tail start {tail_start}, and rewrite lag {}",
                    input.len(),
                    self.logical_len,
                    self.rewrite_lag_bytes
                ),
            ));
        }
        while !input.is_empty() {
            let relative = position.checked_sub(tail_start).ok_or_else(corrupt)?;
            let frame_index =
                usize::try_from(relative / CHUNK_BYTES as u64).map_err(|_| limit())?;
            let within = usize::try_from(relative % CHUNK_BYTES as u64).map_err(|_| limit())?;
            let frame = self.tail.get_mut(frame_index).ok_or_else(corrupt)?;
            let count = input.len().min(frame.len().saturating_sub(within));
            if count == 0 {
                return Err(corrupt());
            }
            frame[within..within + count].copy_from_slice(&input[..count]);
            input = &input[count..];
            position = position.checked_add(count as u64).ok_or_else(limit)?;
        }
        self.position = position;
        Ok(())
    }

    fn read_inner(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.position == self.logical_len || buffer.is_empty() {
            return Ok(0);
        }
        let block = self.position / CHUNK_BYTES as u64;
        let within = (self.position % CHUNK_BYTES as u64) as usize;
        let remaining = usize::try_from((self.logical_len - self.position).min(usize::MAX as u64))
            .map_err(|_| limit())?;
        let count = buffer.len().min(CHUNK_BYTES - within).min(remaining);
        if block == 0 {
            buffer[..count].copy_from_slice(&self.prefix[within..within + count]);
        } else if block - 1 < u64::from(self.body_frames) {
            let frame_index = u32::try_from(block - 1).map_err(|_| limit())?;
            let offset = self
                .data_start
                .checked_add(
                    u64::from(frame_index) * (CHUNK_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64,
                )
                .ok_or_else(limit)?;
            self.file.seek(SeekFrom::Start(offset))?;
            let mut sealed = vec![0u8; CHUNK_BYTES + SEALED_FRAME_OVERHEAD_BYTES];
            self.file.read_exact(&mut sealed)?;
            let plain = self
                .readback
                .open_frame(frame_index, &sealed)
                .map_err(|_| corrupt())?;
            let plain = Zeroizing::new(plain);
            if plain.len() != CHUNK_BYTES {
                return Err(corrupt());
            }
            buffer[..count].copy_from_slice(&plain[within..within + count]);
        } else {
            let tail_index =
                usize::try_from(block - 1 - u64::from(self.body_frames)).map_err(|_| limit())?;
            let frame = self.tail.get(tail_index).ok_or_else(corrupt)?;
            if within + count > frame.len() {
                return Err(corrupt());
            }
            buffer[..count].copy_from_slice(&frame[within..within + count]);
        }
        self.position += count as u64;
        Ok(count)
    }

    /// Finalize the one-use object. The returned file is still unpublished;
    /// its owner must sync it and atomically bind the returned metadata.
    pub fn finish(mut self) -> io::Result<(F, ImmutableBinding)> {
        if self.failed {
            return Err(corrupt());
        }
        self.position = 0;
        let mut logical_hasher = blake3::Hasher::new();
        let mut buffer = Zeroizing::new([0u8; CHUNK_BYTES]);
        loop {
            let count = self.read_inner(&mut buffer[..])?;
            if count == 0 {
                break;
            }
            logical_hasher.update(&buffer[..count]);
        }
        let logical_digest = *logical_hasher.finalize().as_bytes();
        while !self.tail.is_empty() {
            self.seal_front_frame()?;
        }
        let (expected_body, _, _) = layout(self.logical_len)?;
        if self.body_frames != expected_body {
            return Err(corrupt());
        }
        let prefix_frame = self
            .sealer
            .seal_next(&self.prefix)
            .map_err(|_| io::Error::other("encrypted immutable seal failed"))?;
        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&prefix_frame)?;
        let data_frames = self.body_frames.checked_add(1).ok_or_else(limit)?;
        let mut end = [0u8; END_BYTES];
        end[..8].copy_from_slice(END_MAGIC);
        end[8..16].copy_from_slice(&self.logical_len.to_le_bytes());
        end[16..20].copy_from_slice(&data_frames.to_le_bytes());
        end[20..52].copy_from_slice(&logical_digest);
        let terminal = self
            .sealer
            .seal_next(&end)
            .map_err(|_| io::Error::other("encrypted immutable seal failed"))?;
        let terminal_digest = *blake3::hash(&terminal).as_bytes();
        self.file.write_all(&terminal)?;
        self.file.flush()?;
        let (physical_bytes, physical_digest) = digest_reader(&mut self.file)?;
        let binding = ImmutableBinding {
            logical_bytes: self.logical_len,
            logical_digest,
            physical_bytes,
            physical_digest,
            header_digest: self.header_digest,
            terminal_digest,
            data_frames,
        };
        Ok((self.file, binding))
    }
}

impl<F: Read + Write + Seek> Read for EncryptedSink<F> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.failed {
            return Err(corrupt());
        }
        let result = self.read_inner(buffer);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
}

impl<F: Read + Write + Seek> Write for EncryptedSink<F> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.failed {
            return Err(corrupt());
        }
        if buffer.is_empty() {
            return Ok(0);
        }
        let input_len = u64::try_from(buffer.len()).map_err(|_| limit())?;
        let result = if self.position == self.logical_len {
            if self
                .logical_len
                .checked_add(input_len)
                .is_none_or(|end| end > self.max_logical_bytes)
            {
                Err(limit())
            } else {
                self.append_inner(buffer)
            }
        } else if self.position < self.prefix.len() as u64 {
            let start = self.position as usize;
            let prefix_count = buffer.len().min(self.prefix.len() - start);
            self.prefix[start..start + prefix_count].copy_from_slice(&buffer[..prefix_count]);
            let next = self
                .position
                .checked_add(prefix_count as u64)
                .ok_or_else(limit)?;
            if prefix_count == buffer.len() {
                self.position = next;
                Ok(())
            } else {
                self.rewrite_tail(next, &buffer[prefix_count..])
            }
        } else {
            self.rewrite_tail(self.position, buffer)
        };
        if result.is_err() {
            self.failed = true;
        }
        result.map(|()| buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.failed {
            return Err(corrupt());
        }
        self.file.flush()
    }
}

fn body_frame_logical_end(index: u32) -> io::Result<u64> {
    u64::from(index)
        .checked_add(2)
        .and_then(|frames| frames.checked_mul(CHUNK_BYTES as u64))
        .ok_or_else(limit)
}

pub(crate) fn writer_memory_bytes(rewrite_lag_bytes: u64) -> io::Result<usize> {
    let tail_frames = maximum_tail_frames(rewrite_lag_bytes)?;
    let additional_data_frames = tail_frames.checked_sub(1).ok_or_else(limit)?;
    let deque_slots = tail_frames.checked_next_power_of_two().ok_or_else(limit)?;
    additional_data_frames
        .checked_mul(CHUNK_BYTES)
        .and_then(|bytes| {
            deque_slots
                .checked_mul(std::mem::size_of::<Zeroizing<Vec<u8>>>())
                .and_then(|control| bytes.checked_add(control))
        })
        .and_then(|bytes| bytes.checked_add(WRITER_MEMORY_BYTES))
        .ok_or_else(limit)
}

fn maximum_tail_frames(rewrite_lag_bytes: u64) -> io::Result<usize> {
    let rewrite_frames = rewrite_lag_bytes
        .checked_add(CHUNK_BYTES as u64 - 1)
        .ok_or_else(limit)?
        / CHUNK_BYTES as u64;
    usize::try_from(rewrite_frames)
        .map_err(|_| limit())?
        .checked_add(1)
        .ok_or_else(limit)
}

fn allocation_failed() -> io::Error {
    io::Error::other("encrypted immutable allocation failed")
}

impl<F: Read + Write + Seek> Seek for EncryptedSink<F> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        if self.failed {
            return Err(corrupt());
        }
        let next = match position {
            SeekFrom::Start(value) => i128::from(value),
            SeekFrom::Current(delta) => i128::from(self.position) + i128::from(delta),
            SeekFrom::End(delta) => i128::from(self.logical_len) + i128::from(delta),
        };
        if next < 0 || next > i128::from(self.logical_len) {
            self.failed = true;
            return Err(limit());
        }
        self.position = next as u64;
        Ok(self.position)
    }
}
