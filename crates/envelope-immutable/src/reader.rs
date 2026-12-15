use std::io::{self, ErrorKind};

use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_envelope_crypto::{
    KeyProvider, ObjectIdentity, Opener, SEALED_FRAME_OVERHEAD_BYTES, new_opener_for,
};
use zeroize::{Zeroize, Zeroizing};

use crate::{
    CHUNK_BYTES, END_BYTES, END_MAGIC, ImmutableBinding, READER_OPEN_MEMORY_BYTES,
    READER_READ_MEMORY_BYTES, READER_STEADY_MEMORY_BYTES, STRIDE, corrupt, key_error, layout,
    limit,
    source::{PhysicalReadAt, digest_source, read_header},
};

enum FrameInput<'a> {
    Source,
    Capture(&'a mut [u8]),
    Replay(&'a [u8]),
}

/// A preflighted random reader. The parent binding and expected identity must
/// be obtained independently of the ciphertext; each requested frame is
/// authenticated again before its plaintext reaches the caller.
pub struct EncryptedReader<R: PhysicalReadAt> {
    source: R,
    opener: Opener,
    binding: ImmutableBinding,
    data_start: u64,
    body_frames: u32,
    prefix_len: usize,
    last_body_len: usize,
    prefix_offset: u64,
    terminal_offset: u64,
    memory: SharedMemoryBudget,
    _steady_memory: MemoryReservation,
}

impl<R: PhysicalReadAt> std::fmt::Debug for EncryptedReader<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedReader")
            .field("logical_bytes", &self.binding.logical_bytes)
            .field("physical_bytes", &self.binding.physical_bytes)
            .finish_non_exhaustive()
    }
}

impl<R: PhysicalReadAt> EncryptedReader<R> {
    pub fn open(
        source: R,
        provider: &dyn KeyProvider,
        expected_key_id: &str,
        expected_identity: ObjectIdentity,
        binding: ImmutableBinding,
        max_logical_bytes: u64,
        memory: &SharedMemoryBudget,
    ) -> io::Result<Self> {
        if binding.logical_bytes > max_logical_bytes {
            return Err(limit());
        }
        let steady_memory = memory.reserve(READER_STEADY_MEMORY_BYTES).map_err(|_| {
            io::Error::new(
                ErrorKind::WouldBlock,
                "encrypted immutable memory budget exceeded",
            )
        })?;
        let _opening_memory = memory.reserve(READER_OPEN_MEMORY_BYTES).map_err(|_| {
            io::Error::new(
                ErrorKind::WouldBlock,
                "encrypted immutable memory budget exceeded",
            )
        })?;
        let actual_bytes = source.physical_len()?;
        if actual_bytes != binding.physical_bytes {
            return Err(corrupt());
        }
        let (header, data_start) = read_header(&source)?;
        if *blake3::hash(&header).as_bytes() != binding.header_digest {
            return Err(corrupt());
        }
        let (body_frames, prefix_len, last_body_len) = layout(binding.logical_bytes)?;
        let data_frames = body_frames.checked_add(1).ok_or_else(limit)?;
        if binding.data_frames != data_frames {
            return Err(corrupt());
        }
        let prefix_offset = if body_frames == 0 {
            data_start
        } else {
            data_start
                .checked_add(
                    (u64::from(body_frames) - 1)
                        .checked_mul(STRIDE)
                        .ok_or_else(limit)?,
                )
                .and_then(|offset| {
                    offset.checked_add((last_body_len + SEALED_FRAME_OVERHEAD_BYTES) as u64)
                })
                .ok_or_else(limit)?
        };
        let terminal_offset = prefix_offset
            .checked_add((prefix_len + SEALED_FRAME_OVERHEAD_BYTES) as u64)
            .ok_or_else(limit)?;
        let expected_bytes = terminal_offset
            .checked_add((END_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64)
            .ok_or_else(limit)?;
        if expected_bytes != binding.physical_bytes {
            return Err(corrupt());
        }
        let physical_digest = digest_source(&source, actual_bytes)?;
        if physical_digest != binding.physical_digest {
            return Err(corrupt());
        }
        let opener = new_opener_for(provider, expected_key_id, expected_identity, &header)
            .map_err(key_error)?;
        let reader = Self {
            source,
            opener,
            binding,
            data_start,
            body_frames,
            prefix_len,
            last_body_len,
            prefix_offset,
            terminal_offset,
            memory: memory.clone(),
            _steady_memory: steady_memory,
        };
        reader.preflight()?;
        Ok(reader)
    }

    pub fn len(&self) -> u64 {
        self.binding.logical_bytes
    }

    pub fn is_empty(&self) -> bool {
        self.binding.logical_bytes == 0
    }

    fn read_frame<'a>(
        &self,
        index: u32,
        offset: u64,
        plaintext_len: usize,
        input: &mut FrameInput<'_>,
        scratch: &'a mut Zeroizing<Vec<u8>>,
    ) -> io::Result<&'a [u8]> {
        let sealed_len = plaintext_len
            .checked_add(SEALED_FRAME_OVERHEAD_BYTES)
            .ok_or_else(limit)?;
        // Clear even a longer preceding frame before exposing the destination
        // to the physical source. Forward traversal starts with the largest
        // frame in the range, so the first reservation covers all later frames.
        scratch.as_mut_slice().zeroize();
        if scratch.capacity() < sealed_len {
            let additional = sealed_len - scratch.len();
            scratch.try_reserve_exact(additional).map_err(|_| limit())?;
        }
        scratch.resize(sealed_len, 0);
        match input {
            FrameInput::Source => self.source.read_exact_at(offset, scratch)?,
            FrameInput::Capture(storage) => {
                let frame = storage.split_off_mut(..sealed_len).ok_or_else(limit)?;
                self.source.read_exact_at(offset, frame)?;
                scratch.copy_from_slice(frame);
            }
            FrameInput::Replay(storage) => {
                scratch.copy_from_slice(storage.split_off(..sealed_len).ok_or_else(corrupt)?);
            }
        }
        self.opener
            .open_frame_in_place(index, scratch)
            .map_err(|_| corrupt())?;
        if scratch.len() != plaintext_len {
            return Err(corrupt());
        }
        Ok(scratch)
    }

    fn preflight(&self) -> io::Result<()> {
        let mut terminal_frame = [0u8; END_BYTES + SEALED_FRAME_OVERHEAD_BYTES];
        self.source
            .read_exact_at(self.terminal_offset, &mut terminal_frame)?;
        if *blake3::hash(&terminal_frame).as_bytes() != self.binding.terminal_digest {
            return Err(corrupt());
        }
        let terminal = Zeroizing::new(
            self.opener
                .open_frame(self.binding.data_frames, &terminal_frame)
                .map_err(|_| corrupt())?,
        );
        if terminal.len() != END_BYTES
            || &terminal[..8] != END_MAGIC
            || terminal[8..16] != self.binding.logical_bytes.to_le_bytes()
            || terminal[16..20] != self.binding.data_frames.to_le_bytes()
            || terminal[20..52] != self.binding.logical_digest
        {
            return Err(corrupt());
        }
        let mut scratch = Zeroizing::new(Vec::new());
        let prefix = self.read_frame(
            self.body_frames,
            self.prefix_offset,
            self.prefix_len,
            &mut FrameInput::Source,
            &mut scratch,
        )?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(prefix);
        for index in 0..self.body_frames {
            let offset = self
                .data_start
                .checked_add(u64::from(index).checked_mul(STRIDE).ok_or_else(limit)?)
                .ok_or_else(limit)?;
            let count = if index + 1 == self.body_frames {
                self.last_body_len
            } else {
                CHUNK_BYTES
            };
            let plain =
                self.read_frame(index, offset, count, &mut FrameInput::Source, &mut scratch)?;
            hasher.update(plain);
        }
        if hasher.finalize().as_bytes() != &self.binding.logical_digest {
            return Err(corrupt());
        }
        Ok(())
    }

    /// The caller buffer is zeroed if any covered frame fails authentication
    /// or I/O, so a multi-frame request never exposes a partial result.
    pub fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.read_with_input(offset, buffer, FrameInput::Source)
            .map(|_| ())
    }

    /// Prepaid storage for an unaligned range no longer than one logical chunk.
    pub fn capture_capacity(maximum_range: usize) -> Option<usize> {
        (1..=CHUNK_BYTES)
            .contains(&maximum_range)
            .then_some(2 * STRIDE as usize)
    }

    /// Capture only the covered ciphertext frames, in logical access order.
    pub fn capture_at(
        &self,
        offset: u64,
        buffer: &mut [u8],
        sealed: &mut [u8],
    ) -> io::Result<usize> {
        let capacity = sealed.len();
        self.read_with_input(offset, buffer, FrameInput::Capture(sealed))
            .map(|remaining| capacity - remaining)
    }

    /// Authenticate all frames against the original binding and requested position.
    pub fn replay_at(&self, offset: u64, buffer: &mut [u8], sealed: &[u8]) -> io::Result<()> {
        self.read_with_input(offset, buffer, FrameInput::Replay(sealed))
            .map(|_| ())
    }

    fn read_with_input(
        &self,
        offset: u64,
        buffer: &mut [u8],
        mut input: FrameInput<'_>,
    ) -> io::Result<usize> {
        let result = (|| {
            let _read_memory = self.memory.reserve(READER_READ_MEMORY_BYTES).map_err(|_| {
                io::Error::new(
                    ErrorKind::WouldBlock,
                    "encrypted immutable memory budget exceeded",
                )
            })?;
            self.read_exact_at_inner(offset, buffer, &mut input)?;
            match input {
                FrameInput::Capture(rest) => Ok(rest.len()),
                FrameInput::Replay(rest) if !rest.is_empty() => Err(corrupt()),
                _ => Ok(0),
            }
        })();
        if result.is_err() {
            buffer.fill(0);
        }
        result
    }

    fn read_exact_at_inner(
        &self,
        offset: u64,
        mut buffer: &mut [u8],
        input: &mut FrameInput<'_>,
    ) -> io::Result<()> {
        let length = u64::try_from(buffer.len()).map_err(|_| limit())?;
        if offset
            .checked_add(length)
            .is_none_or(|end| end > self.binding.logical_bytes)
        {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "encrypted immutable range exceeds length",
            ));
        }
        let mut position = offset;
        let mut scratch = Zeroizing::new(Vec::new());
        while !buffer.is_empty() {
            let block = position / CHUNK_BYTES as u64;
            let within = (position % CHUNK_BYTES as u64) as usize;
            let count = buffer.len().min(CHUNK_BYTES - within);
            let (frame_index, frame_offset, frame_len) = if block == 0 {
                (self.body_frames, self.prefix_offset, self.prefix_len)
            } else {
                let index = u32::try_from(block - 1).map_err(|_| limit())?;
                if index >= self.body_frames {
                    return Err(corrupt());
                }
                let frame_offset = self
                    .data_start
                    .checked_add(u64::from(index).checked_mul(STRIDE).ok_or_else(limit)?)
                    .ok_or_else(limit)?;
                let frame_len = if index + 1 == self.body_frames {
                    self.last_body_len
                } else {
                    CHUNK_BYTES
                };
                (index, frame_offset, frame_len)
            };
            if within + count > frame_len {
                return Err(corrupt());
            }
            let plain =
                self.read_frame(frame_index, frame_offset, frame_len, input, &mut scratch)?;
            let (head, rest) = buffer.split_at_mut(count);
            head.copy_from_slice(&plain[within..within + count]);
            buffer = rest;
            position += count as u64;
        }
        Ok(())
    }
}
