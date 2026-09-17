use std::{
    io::{Read, Seek, SeekFrom},
    ops::Range,
    sync::Arc,
};

use cognivium_common::{Digest, Result};

use crate::{
    AuthenticatedRangeProof, FullPayloadProof, IntegrityTreeAlgorithm, IntegrityTreeRegistry,
    LeafRange, ProgressiveRangeProof, TreeBuildPlan, TreeEnvelope, TreeLimits, corrupt,
    format::{decode_and_validate_header, digest_bytes},
    io_error, limit,
};

#[derive(Debug)]
pub struct TreeIndex {
    envelope: TreeEnvelope,
    plan: TreeBuildPlan,
    sidecar: Vec<u8>,
    algorithm: Arc<dyn IntegrityTreeAlgorithm>,
    config_digest: [u8; 32],
}

impl TreeIndex {
    pub fn open(
        reader: &mut impl Read,
        envelope: TreeEnvelope,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
    ) -> Result<Self> {
        envelope.validate()?;
        let configuration = crate::TreeConfiguration::new(
            envelope.descriptor.algorithm,
            envelope.descriptor.leaf_bytes,
            envelope.descriptor.algorithm_config.clone(),
        )?;
        let plan = TreeBuildPlan::new(
            envelope.descriptor.payload_bytes,
            configuration,
            registry,
            limits,
        )?;
        if envelope.sidecar_bytes != plan.sidecar_bytes
            || envelope.descriptor.leaf_count != plan.leaf_count
            || envelope.descriptor.node_count != plan.node_count
            || envelope.descriptor.level_count != plan.level_counts.len() as u32
        {
            return Err(corrupt(
                "integrity envelope shape differs from its canonical plan",
            ));
        }
        let length = usize::try_from(envelope.sidecar_bytes)
            .map_err(|_| limit("integrity sidecar exceeds usize"))?;
        let mut sidecar = Vec::new();
        sidecar
            .try_reserve_exact(length)
            .map_err(|_| limit("integrity sidecar allocation failed"))?;
        sidecar.resize(length, 0_u8);
        reader.read_exact(&mut sidecar).map_err(io_error)?;
        require_eof(reader)?;
        if Digest::blake3(&sidecar) != envelope.sidecar_digest {
            return Err(corrupt("integrity sidecar digest differs"));
        }
        decode_and_validate_header(&sidecar, &envelope.descriptor, &plan)?;
        let algorithm = registry.resolve(envelope.descriptor.algorithm)?;
        let config_digest = plan.configuration.canonical_digest_bytes();
        let index = Self {
            envelope,
            plan,
            sidecar,
            algorithm,
            config_digest,
        };
        index.verify_stored_tree()?;
        Ok(index)
    }

    pub fn envelope(&self) -> &TreeEnvelope {
        &self.envelope
    }

    pub fn resident_bytes(&self) -> usize {
        self.plan.resident_bytes
    }

    pub fn verify_range(
        &self,
        payload: &mut (impl Read + Seek),
        requested: Range<u64>,
        maximum_read_bytes: u64,
    ) -> Result<AuthenticatedRangeProof> {
        if requested.start > requested.end || requested.end > self.plan.payload_bytes {
            return Err(crate::invalid("integrity range is outside the payload"));
        }
        if requested.is_empty() && self.plan.payload_bytes != 0 {
            return Err(crate::invalid(
                "an empty range cannot prove nonempty payload content",
            ));
        }
        self.require_payload_length(payload)?;
        let leaf_bytes = u64::from(self.plan.configuration.leaf_bytes);
        let first_leaf = if self.plan.payload_bytes == 0 {
            0
        } else {
            requested.start / leaf_bytes
        };
        let end_leaf = if self.plan.payload_bytes == 0 {
            1
        } else {
            requested
                .end
                .checked_add(leaf_bytes - 1)
                .ok_or_else(|| limit("integrity range leaf rounding overflows"))?
                / leaf_bytes
        };
        let verified_offset = first_leaf
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("integrity verified offset overflows"))?;
        let verified_end = end_leaf
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("integrity verified end overflows"))?
            .min(self.plan.payload_bytes);
        let verified_bytes = verified_end
            .checked_sub(verified_offset)
            .ok_or_else(|| corrupt("integrity verified range underflows"))?;
        if verified_bytes > maximum_read_bytes {
            return Err(limit("integrity range exceeds its read-byte limit"));
        }
        payload
            .seek(SeekFrom::Start(verified_offset))
            .map_err(io_error)?;
        let mut buffer = self.allocate_leaf_buffer()?;
        for ordinal in first_leaf..end_leaf {
            let length = self.leaf_length(ordinal)?;
            payload
                .read_exact(&mut buffer[..length])
                .map_err(io_error)?;
            let actual = self
                .algorithm
                .hash_leaf(&self.config_digest, ordinal, &buffer[..length]);
            if actual != self.node(ordinal)? {
                return Err(corrupt(format!("integrity payload leaf {ordinal} differs")));
            }
        }
        Ok(AuthenticatedRangeProof {
            requested_offset: requested.start,
            requested_bytes: requested.end - requested.start,
            verified_offset,
            verified_bytes,
            leaves: LeafRange {
                first: first_leaf,
                end: end_leaf,
            },
            root_digest: self.envelope.descriptor.root_digest.clone(),
        })
    }

    /// Authenticates an exact, nonempty interval of leaf ordinals.
    ///
    /// Empty payloads still have one canonical zero-length leaf, so callers
    /// advance them with `0..1` while reading zero payload bytes.
    pub fn verify_leaf_range(
        &self,
        payload: &mut (impl Read + Seek),
        leaves: Range<u64>,
        maximum_read_bytes: u64,
    ) -> Result<ProgressiveRangeProof> {
        if leaves.start >= leaves.end || leaves.end > self.plan.leaf_count {
            return Err(crate::invalid(
                "integrity progressive leaf range is outside the payload",
            ));
        }
        let leaf_bytes = u64::from(self.plan.configuration.leaf_bytes);
        let verified_offset = leaves
            .start
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("integrity progressive offset overflows"))?
            .min(self.plan.payload_bytes);
        let verified_end = leaves
            .end
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("integrity progressive end overflows"))?
            .min(self.plan.payload_bytes);
        let range = verified_offset..verified_end;
        let proof = self.verify_range(payload, range, maximum_read_bytes)?;
        if proof.leaves.first != leaves.start || proof.leaves.end != leaves.end {
            return Err(corrupt(
                "integrity progressive range did not map to the requested leaves",
            ));
        }
        let leaves = LeafRange {
            first: leaves.start,
            end: leaves.end,
        };
        let coverage_event_digest = progressive_event_digest(
            &self.envelope,
            &leaves,
            proof.verified_offset,
            proof.verified_bytes,
        );
        Ok(ProgressiveRangeProof {
            algorithm: self.envelope.descriptor.algorithm,
            algorithm_config_digest: self.envelope.descriptor.algorithm_config_digest.clone(),
            root_digest: self.envelope.descriptor.root_digest.clone(),
            sidecar_digest: self.envelope.sidecar_digest.clone(),
            payload_bytes: self.plan.payload_bytes,
            leaf_count: self.plan.leaf_count,
            leaves,
            verified_offset: proof.verified_offset,
            verified_bytes: proof.verified_bytes,
            coverage_event_digest,
        })
    }

    pub fn full_scrub(&self, payload: &mut (impl Read + Seek)) -> Result<FullPayloadProof> {
        self.require_payload_length(payload)?;
        payload.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let mut buffer = self.allocate_leaf_buffer()?;
        let mut file_hasher = blake3::Hasher::new();
        for ordinal in 0..self.plan.leaf_count {
            let length = self.leaf_length(ordinal)?;
            payload
                .read_exact(&mut buffer[..length])
                .map_err(io_error)?;
            file_hasher.update(&buffer[..length]);
            let actual = self
                .algorithm
                .hash_leaf(&self.config_digest, ordinal, &buffer[..length]);
            if actual != self.node(ordinal)? {
                return Err(corrupt(format!("integrity payload leaf {ordinal} differs")));
            }
        }
        let file_digest = Digest::from_blake3_bytes(*file_hasher.finalize().as_bytes());
        if file_digest != self.envelope.descriptor.file_digest {
            return Err(corrupt("integrity full file digest differs"));
        }
        Ok(FullPayloadProof {
            payload_bytes: self.plan.payload_bytes,
            leaf_count: self.plan.leaf_count,
            root_digest: self.envelope.descriptor.root_digest.clone(),
            file_digest,
        })
    }

    pub fn differing_leaf_ranges(
        &self,
        other: &Self,
        maximum_ranges: usize,
    ) -> Result<Vec<LeafRange>> {
        if maximum_ranges == 0 {
            return Err(crate::invalid(
                "integrity difference range limit must be nonzero",
            ));
        }
        if self.plan.configuration != other.plan.configuration
            || self.plan.payload_bytes != other.plan.payload_bytes
            || self.plan.leaf_count != other.plan.leaf_count
        {
            return Err(crate::invalid(
                "integrity trees require identical shape for leaf differences",
            ));
        }
        if self.envelope.descriptor.root_digest == other.envelope.descriptor.root_digest {
            return Ok(Vec::new());
        }
        let mut ranges = Vec::new();
        let mut start = None;
        for ordinal in 0..self.plan.leaf_count {
            if self.node(ordinal)? != other.node(ordinal)? {
                start.get_or_insert(ordinal);
            } else if let Some(first) = start.take() {
                push_range(&mut ranges, first, ordinal, maximum_ranges)?;
            }
        }
        if let Some(first) = start {
            push_range(&mut ranges, first, self.plan.leaf_count, maximum_ranges)?;
        }
        Ok(ranges)
    }

    fn verify_stored_tree(&self) -> Result<()> {
        for level in 1..self.plan.level_counts.len() {
            let child_offset = self.plan.level_offsets[level - 1];
            let child_count = self.plan.level_counts[level - 1];
            let parent_offset = self.plan.level_offsets[level];
            for ordinal in 0..self.plan.level_counts[level] {
                let relative_left = ordinal
                    .checked_mul(2)
                    .ok_or_else(|| limit("integrity stored child ordinal overflows"))?;
                let left = self.node(child_offset + relative_left)?;
                let right = if relative_left + 1 < child_count {
                    Some(self.node(child_offset + relative_left + 1)?)
                } else {
                    None
                };
                let expected = self.algorithm.hash_parent(
                    &self.config_digest,
                    u32::try_from(level)
                        .map_err(|_| limit("integrity stored level exceeds u32"))?,
                    ordinal,
                    &left,
                    right.as_ref(),
                );
                if expected != self.node(parent_offset + ordinal)? {
                    return Err(corrupt(format!(
                        "integrity stored parent differs at level {level} ordinal {ordinal}"
                    )));
                }
            }
        }
        if self.node(self.plan.node_count - 1)?
            != digest_bytes(&self.envelope.descriptor.root_digest)?
        {
            return Err(corrupt("integrity stored root differs from its descriptor"));
        }
        Ok(())
    }

    fn require_payload_length(&self, payload: &mut (impl Read + Seek)) -> Result<()> {
        let length = payload.seek(SeekFrom::End(0)).map_err(io_error)?;
        if length != self.plan.payload_bytes {
            return Err(corrupt("integrity payload length differs"));
        }
        Ok(())
    }

    fn leaf_length(&self, ordinal: u64) -> Result<usize> {
        if ordinal >= self.plan.leaf_count {
            return Err(corrupt("integrity leaf ordinal is outside the payload"));
        }
        if self.plan.payload_bytes == 0 {
            return Ok(0);
        }
        let offset = ordinal
            .checked_mul(u64::from(self.plan.configuration.leaf_bytes))
            .ok_or_else(|| limit("integrity leaf offset overflows"))?;
        usize::try_from(
            self.plan
                .payload_bytes
                .checked_sub(offset)
                .ok_or_else(|| corrupt("integrity leaf offset exceeds payload"))?
                .min(u64::from(self.plan.configuration.leaf_bytes)),
        )
        .map_err(|_| limit("integrity leaf length exceeds usize"))
    }

    fn allocate_leaf_buffer(&self) -> Result<Vec<u8>> {
        let length = self.plan.configuration.leaf_bytes as usize;
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(length)
            .map_err(|_| limit("integrity leaf-buffer allocation failed"))?;
        buffer.resize(length, 0_u8);
        Ok(buffer)
    }

    fn node(&self, ordinal: u64) -> Result<[u8; 32]> {
        let offset = usize::try_from(self.plan.node_offset_bytes(ordinal)?)
            .map_err(|_| limit("integrity node offset exceeds usize"))?;
        let end = offset
            .checked_add(32)
            .ok_or_else(|| limit("integrity node end overflows"))?;
        self.sidecar
            .get(offset..end)
            .ok_or_else(|| corrupt("integrity node is truncated"))?
            .try_into()
            .map_err(|_| corrupt("integrity node width differs"))
    }
}

fn progressive_event_digest(
    envelope: &TreeEnvelope,
    leaves: &LeafRange,
    verified_offset: u64,
    verified_bytes: u64,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-integrity-progressive-range-v1\0");
    hasher.update(&envelope.descriptor.algorithm.id.to_be_bytes());
    hasher.update(&envelope.descriptor.algorithm.version.to_be_bytes());
    update_digest(&mut hasher, &envelope.descriptor.algorithm_config_digest);
    update_digest(&mut hasher, &envelope.descriptor.root_digest);
    update_digest(&mut hasher, &envelope.sidecar_digest);
    hasher.update(&envelope.descriptor.payload_bytes.to_be_bytes());
    hasher.update(&envelope.descriptor.leaf_count.to_be_bytes());
    hasher.update(&leaves.first.to_be_bytes());
    hasher.update(&leaves.end.to_be_bytes());
    hasher.update(&verified_offset.to_be_bytes());
    hasher.update(&verified_bytes.to_be_bytes());
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    hasher.update(&(digest.algorithm.len() as u64).to_be_bytes());
    hasher.update(digest.algorithm.as_bytes());
    hasher.update(&(digest.value.len() as u64).to_be_bytes());
    hasher.update(digest.value.as_bytes());
}

fn require_eof(reader: &mut impl Read) -> Result<()> {
    let mut byte = [0_u8; 1];
    loop {
        match reader.read(&mut byte) {
            Ok(0) => return Ok(()),
            Ok(_) => return Err(corrupt("integrity sidecar has trailing bytes")),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(io_error(error)),
        }
    }
}

fn push_range(
    ranges: &mut Vec<LeafRange>,
    first: u64,
    end: u64,
    maximum_ranges: usize,
) -> Result<()> {
    if ranges.len() >= maximum_ranges {
        return Err(limit("integrity difference range count exceeds its limit"));
    }
    ranges.push(LeafRange { first, end });
    Ok(())
}
