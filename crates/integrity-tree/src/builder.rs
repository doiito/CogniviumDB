use std::io::{Read, Write};

use cognivium_common::{Digest, Result};

use crate::{
    IntegrityTreeRegistry, TreeBuildPlan, TreeDescriptor, TreeEnvelope, format::encode_header,
    io_error,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeBuildReceipt {
    pub envelope: TreeEnvelope,
    pub resident_bytes: usize,
    pub scratch_peak_bytes: u64,
    pub scratch_file_count: usize,
}

pub fn build_tree(
    reader: &mut impl Read,
    writer: &mut impl Write,
    plan: &TreeBuildPlan,
    registry: &IntegrityTreeRegistry,
) -> Result<TreeBuildReceipt> {
    let algorithm = registry.require(plan.configuration.algorithm)?;
    algorithm.validate_config(&plan.configuration.algorithm_config)?;
    let config_digest = plan.configuration.canonical_digest();
    let config_digest_bytes = plan.configuration.canonical_digest_bytes();
    let node_capacity = usize::try_from(plan.node_count)
        .map_err(|_| crate::limit("integrity node count exceeds usize"))?;
    let mut nodes = Vec::<[u8; 32]>::new();
    nodes
        .try_reserve_exact(node_capacity)
        .map_err(|_| crate::limit("integrity node allocation failed"))?;
    let buffer_length = plan.configuration.leaf_bytes as usize;
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(buffer_length)
        .map_err(|_| crate::limit("integrity leaf-buffer allocation failed"))?;
    buffer.resize(buffer_length, 0_u8);
    let mut file_hasher = blake3::Hasher::new();
    let mut remaining = plan.payload_bytes;
    for ordinal in 0..plan.leaf_count {
        let length = if plan.payload_bytes == 0 {
            0
        } else {
            usize::try_from(remaining.min(u64::from(plan.configuration.leaf_bytes)))
                .map_err(|_| crate::limit("integrity leaf length exceeds usize"))?
        };
        read_exact(reader, &mut buffer[..length])?;
        file_hasher.update(&buffer[..length]);
        nodes.push(algorithm.hash_leaf(&config_digest_bytes, ordinal, &buffer[..length]));
        remaining = remaining
            .checked_sub(length as u64)
            .ok_or_else(|| crate::corrupt("integrity payload remaining bytes underflow"))?;
    }
    if remaining != 0 {
        return Err(crate::corrupt(
            "integrity builder did not consume the declared payload",
        ));
    }
    require_eof(reader)?;

    for level in 1..plan.level_counts.len() {
        let child_offset = usize::try_from(plan.level_offsets[level - 1])
            .map_err(|_| crate::limit("integrity child offset exceeds usize"))?;
        let child_count = usize::try_from(plan.level_counts[level - 1])
            .map_err(|_| crate::limit("integrity child count exceeds usize"))?;
        let parent_count = plan.level_counts[level];
        for ordinal in 0..parent_count {
            let left_index = child_offset
                .checked_add(
                    usize::try_from(
                        ordinal
                            .checked_mul(2)
                            .ok_or_else(|| crate::limit("integrity child ordinal overflows"))?,
                    )
                    .map_err(|_| crate::limit("integrity child ordinal exceeds usize"))?,
                )
                .ok_or_else(|| crate::limit("integrity child index overflows"))?;
            let left = nodes[left_index];
            let relative_right = usize::try_from(
                ordinal
                    .checked_mul(2)
                    .and_then(|value| value.checked_add(1))
                    .ok_or_else(|| crate::limit("integrity right child ordinal overflows"))?,
            )
            .map_err(|_| crate::limit("integrity right child ordinal exceeds usize"))?;
            let right = if relative_right < child_count {
                Some(nodes[child_offset + relative_right])
            } else {
                None
            };
            nodes.push(
                algorithm.hash_parent(
                    &config_digest_bytes,
                    u32::try_from(level)
                        .map_err(|_| crate::limit("integrity parent level exceeds u32"))?,
                    ordinal,
                    &left,
                    right.as_ref(),
                ),
            );
        }
    }
    if nodes.len() != node_capacity {
        return Err(crate::corrupt(
            "integrity builder node count differs from its plan",
        ));
    }
    let root = *nodes
        .last()
        .ok_or_else(|| crate::corrupt("integrity builder produced no root"))?;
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
    for node in &nodes {
        write_hashed(writer, node, &mut sidecar_hasher)?;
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
        scratch_peak_bytes: 0,
        scratch_file_count: 0,
    })
}

fn read_exact(reader: &mut impl Read, bytes: &mut [u8]) -> Result<()> {
    reader.read_exact(bytes).map_err(io_error)
}

fn require_eof(reader: &mut impl Read) -> Result<()> {
    let mut byte = [0_u8; 1];
    loop {
        match reader.read(&mut byte) {
            Ok(0) => return Ok(()),
            Ok(_) => {
                return Err(crate::corrupt(
                    "integrity payload exceeds its declared length",
                ));
            }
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
