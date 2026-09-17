use std::io::{Read, Write};

use cognivium_common::{Digest, Result};

use crate::{
    IntegrityTreeRegistry, TreeBuildReceipt, TreeDescriptor, TreeEnvelope, TreeExternalBuildPlan,
    format::encode_header,
    io_error,
    plan::{DIGEST_BYTES, EXTERNAL_READ_BUFFER_BYTES, EXTERNAL_WRITE_BUFFER_BYTES},
};

/// Store-owned scratch used by the fixed-memory builder.
///
/// Implementations must create destinations exclusively, verify the declared
/// lengths, and remove every still-owned private level when dropped after an
/// error or unwind. All callbacks consume sequential streams; the SPI exposes
/// no seek operation by design.
pub trait TreeBuildWorkspace {
    fn write_level(
        &mut self,
        level: u32,
        expected_bytes: u64,
        emit: &mut dyn FnMut(&mut dyn Write) -> Result<()>,
    ) -> Result<()>;

    fn transform_level(
        &mut self,
        source_level: u32,
        source_bytes: u64,
        target_level: u32,
        target_bytes: u64,
        transform: &mut dyn FnMut(&mut dyn Read, &mut dyn Write) -> Result<()>,
    ) -> Result<()>;

    fn read_level(
        &mut self,
        level: u32,
        expected_bytes: u64,
        consume: &mut dyn FnMut(&mut dyn Read) -> Result<()>,
    ) -> Result<()>;

    fn remove_level(&mut self, level: u32) -> Result<()>;
}

pub fn build_tree_external(
    reader: &mut impl Read,
    writer: &mut impl Write,
    workspace: &mut dyn TreeBuildWorkspace,
    plan: &TreeExternalBuildPlan,
    registry: &IntegrityTreeRegistry,
) -> Result<TreeBuildReceipt> {
    let algorithm = registry.require(plan.configuration.algorithm)?;
    algorithm.validate_config(&plan.configuration.algorithm_config)?;
    let config_digest = plan.configuration.canonical_digest();
    let config_digest_bytes = plan.configuration.canonical_digest_bytes();

    // Complete all fallible resident allocations before workspace or payload I/O.
    let mut leaf_buffer = allocate_buffer(plan.configuration.leaf_bytes as usize)?;
    let mut read_buffer = allocate_capacity(EXTERNAL_READ_BUFFER_BYTES)?;
    let mut write_buffer = allocate_capacity(EXTERNAL_WRITE_BUFFER_BYTES)?;
    let mut file_hasher = blake3::Hasher::new();

    let leaf_bytes = plan.level_scratch_bytes[0];
    let mut emit_leaves = |output: &mut dyn Write| -> Result<()> {
        let mut exact = ExactWriter::new(output, leaf_bytes);
        let mut remaining = plan.payload_bytes;
        for ordinal in 0..plan.leaf_count {
            let length = if plan.payload_bytes == 0 {
                0
            } else {
                usize::try_from(remaining.min(u64::from(plan.configuration.leaf_bytes)))
                    .map_err(|_| crate::limit("integrity leaf length exceeds usize"))?
            };
            read_exact(reader, &mut leaf_buffer[..length])?;
            file_hasher.update(&leaf_buffer[..length]);
            let digest = algorithm.hash_leaf(&config_digest_bytes, ordinal, &leaf_buffer[..length]);
            push_digest(&mut exact, &mut write_buffer, &digest)?;
            remaining = remaining
                .checked_sub(length as u64)
                .ok_or_else(|| crate::corrupt("integrity payload remaining bytes underflow"))?;
        }
        flush_buffer(&mut exact, &mut write_buffer)?;
        exact.finish()?;
        if remaining != 0 {
            return Err(crate::corrupt(
                "integrity external builder did not consume the declared payload",
            ));
        }
        require_eof(reader, "integrity payload exceeds its declared length")
    };
    workspace.write_level(0, leaf_bytes, &mut emit_leaves)?;

    for level in 1..plan.level_counts.len() {
        let child_count = plan.level_counts[level - 1];
        let parent_count = plan.level_counts[level];
        let source_bytes = plan.level_scratch_bytes[level - 1];
        let target_bytes = plan.level_scratch_bytes[level];
        let parent_level =
            u32::try_from(level).map_err(|_| crate::limit("integrity parent level exceeds u32"))?;
        let mut transform = |input: &mut dyn Read, output: &mut dyn Write| -> Result<()> {
            transform_level(
                input,
                output,
                &mut read_buffer,
                &mut write_buffer,
                child_count,
                parent_count,
                parent_level,
                &config_digest_bytes,
                algorithm,
            )
        };
        workspace.transform_level(
            parent_level - 1,
            source_bytes,
            parent_level,
            target_bytes,
            &mut transform,
        )?;
    }

    let root_level = u32::try_from(plan.level_counts.len() - 1)
        .map_err(|_| crate::limit("integrity root level exceeds u32"))?;
    let mut root = [0_u8; DIGEST_BYTES as usize];
    let mut read_root = |input: &mut dyn Read| -> Result<()> {
        read_exact(input, &mut root)?;
        require_eof(input, "integrity root scratch has trailing bytes")
    };
    workspace.read_level(root_level, DIGEST_BYTES, &mut read_root)?;

    let file_digest = Digest::from_blake3_bytes(*file_hasher.finalize().as_bytes());
    let descriptor = TreeDescriptor {
        format_version: crate::FORMAT_VERSION,
        algorithm: plan.configuration.algorithm,
        algorithm_config: plan.configuration.algorithm_config.clone(),
        algorithm_config_digest: config_digest,
        leaf_bytes: plan.configuration.leaf_bytes,
        payload_bytes: plan.payload_bytes,
        leaf_count: plan.leaf_count,
        node_count: plan.node_count,
        level_count: u32::try_from(plan.level_counts.len())
            .map_err(|_| crate::limit("integrity level count exceeds u32"))?,
        root_digest: Digest::from_blake3_bytes(root),
        file_digest,
    };
    let header = encode_header(&descriptor, plan)?;
    let mut sidecar_hasher = blake3::Hasher::new();
    write_hashed(writer, &header, &mut sidecar_hasher)?;
    for level in 0..plan.level_counts.len() {
        let level_id = u32::try_from(level)
            .map_err(|_| crate::limit("integrity scratch level exceeds u32"))?;
        let expected = plan.level_scratch_bytes[level];
        let mut copy = |input: &mut dyn Read| -> Result<()> {
            copy_hashed_exact(
                input,
                writer,
                expected,
                &mut read_buffer,
                &mut sidecar_hasher,
            )
        };
        workspace.read_level(level_id, expected, &mut copy)?;
        workspace.remove_level(level_id)?;
    }
    writer.flush().map_err(io_error)?;
    let envelope = TreeEnvelope {
        descriptor,
        sidecar_bytes: plan.sidecar_bytes,
        sidecar_digest: Digest::from_blake3_bytes(*sidecar_hasher.finalize().as_bytes()),
    };
    envelope.validate()?;
    Ok(TreeBuildReceipt {
        envelope,
        resident_bytes: plan.resident_bytes,
        scratch_peak_bytes: plan.scratch_peak_bytes,
        scratch_file_count: plan.scratch_file_count(),
    })
}

#[allow(clippy::too_many_arguments)]
fn transform_level(
    input: &mut dyn Read,
    output: &mut dyn Write,
    read_buffer: &mut Vec<u8>,
    write_buffer: &mut Vec<u8>,
    child_count: u64,
    parent_count: u64,
    level: u32,
    config_digest: &[u8; 32],
    algorithm: &dyn crate::IntegrityTreeAlgorithm,
) -> Result<()> {
    let expected_bytes = parent_count
        .checked_mul(DIGEST_BYTES)
        .ok_or_else(|| crate::limit("integrity parent scratch bytes overflow"))?;
    let mut exact = ExactWriter::new(output, expected_bytes);
    let maximum_nodes = u64::try_from(EXTERNAL_READ_BUFFER_BYTES / DIGEST_BYTES as usize)
        .map_err(|_| crate::limit("integrity external read width exceeds u64"))?;
    let mut remaining = child_count;
    let mut parent_ordinal = 0_u64;
    while remaining != 0 {
        let mut batch_nodes = remaining.min(maximum_nodes);
        if remaining > batch_nodes && !batch_nodes.is_multiple_of(2) {
            batch_nodes -= 1;
        }
        let batch_bytes = usize::try_from(
            batch_nodes
                .checked_mul(DIGEST_BYTES)
                .ok_or_else(|| crate::limit("integrity child batch bytes overflow"))?,
        )
        .map_err(|_| crate::limit("integrity child batch exceeds usize"))?;
        read_buffer.resize(batch_bytes, 0);
        read_exact(input, read_buffer)?;
        let mut offset = 0_usize;
        while offset < batch_bytes {
            let left: &[u8; 32] = read_buffer[offset..offset + 32]
                .try_into()
                .expect("digest slice");
            offset += 32;
            let right = if offset < batch_bytes {
                let value: &[u8; 32] = read_buffer[offset..offset + 32]
                    .try_into()
                    .expect("digest slice");
                offset += 32;
                Some(value)
            } else {
                None
            };
            let digest = algorithm.hash_parent(config_digest, level, parent_ordinal, left, right);
            push_digest(&mut exact, write_buffer, &digest)?;
            parent_ordinal = parent_ordinal
                .checked_add(1)
                .ok_or_else(|| crate::limit("integrity parent ordinal overflows"))?;
        }
        remaining -= batch_nodes;
    }
    flush_buffer(&mut exact, write_buffer)?;
    exact.finish()?;
    if parent_ordinal != parent_count {
        return Err(crate::corrupt(
            "integrity external builder parent count differs from its plan",
        ));
    }
    require_eof(input, "integrity child scratch has trailing bytes")
}

fn copy_hashed_exact(
    input: &mut dyn Read,
    output: &mut impl Write,
    expected: u64,
    buffer: &mut Vec<u8>,
    hasher: &mut blake3::Hasher,
) -> Result<()> {
    let mut remaining = expected;
    while remaining != 0 {
        let length = usize::try_from(remaining.min(EXTERNAL_READ_BUFFER_BYTES as u64))
            .map_err(|_| crate::limit("integrity scratch copy width exceeds usize"))?;
        buffer.resize(length, 0);
        read_exact(input, buffer)?;
        write_hashed(output, buffer, hasher)?;
        remaining -= length as u64;
    }
    require_eof(input, "integrity scratch level has trailing bytes")
}

fn allocate_buffer(length: usize) -> Result<Vec<u8>> {
    let mut value = allocate_capacity(length)?;
    value.resize(length, 0);
    Ok(value)
}

fn allocate_capacity(capacity: usize) -> Result<Vec<u8>> {
    let mut value = Vec::new();
    value
        .try_reserve_exact(capacity)
        .map_err(|_| crate::limit("integrity external buffer allocation failed"))?;
    Ok(value)
}

fn push_digest(output: &mut impl Write, buffer: &mut Vec<u8>, digest: &[u8; 32]) -> Result<()> {
    if buffer.len() + digest.len() > buffer.capacity() {
        flush_buffer(output, buffer)?;
    }
    buffer.extend_from_slice(digest);
    Ok(())
}

fn flush_buffer(output: &mut impl Write, buffer: &mut Vec<u8>) -> Result<()> {
    output.write_all(buffer).map_err(io_error)?;
    buffer.clear();
    Ok(())
}

fn read_exact(reader: &mut dyn Read, bytes: &mut [u8]) -> Result<()> {
    reader.read_exact(bytes).map_err(io_error)
}

fn require_eof(reader: &mut dyn Read, message: &'static str) -> Result<()> {
    let mut byte = [0_u8; 1];
    loop {
        match reader.read(&mut byte) {
            Ok(0) => return Ok(()),
            Ok(_) => return Err(crate::corrupt(message)),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(io_error(error)),
        }
    }
}

fn write_hashed(writer: &mut impl Write, bytes: &[u8], hasher: &mut blake3::Hasher) -> Result<()> {
    writer.write_all(bytes).map_err(io_error)?;
    hasher.update(bytes);
    Ok(())
}

struct ExactWriter<'a> {
    inner: &'a mut dyn Write,
    expected: u64,
    written: u64,
}

impl<'a> ExactWriter<'a> {
    fn new(inner: &'a mut dyn Write, expected: u64) -> Self {
        Self {
            inner,
            expected,
            written: 0,
        }
    }

    fn finish(&mut self) -> Result<()> {
        if self.written != self.expected {
            return Err(crate::corrupt(
                "integrity scratch writer produced an unexpected length",
            ));
        }
        self.inner.flush().map_err(io_error)
    }
}

impl Write for ExactWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let remaining = self.expected.saturating_sub(self.written);
        if bytes.len() as u64 > remaining {
            return Err(std::io::Error::other(
                "integrity scratch writer exceeded its frozen length",
            ));
        }
        let written = self.inner.write(bytes)?;
        self.written = self
            .written
            .checked_add(written as u64)
            .ok_or_else(|| std::io::Error::other("integrity scratch byte count overflow"))?;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}
