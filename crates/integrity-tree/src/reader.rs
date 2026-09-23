use std::{
    fmt,
    io::{Read, Seek, SeekFrom},
    ops::Range,
    sync::{Arc, Mutex},
};

use cognivium_common::{Deadline, Digest, Result};

use crate::{
    AuthenticatedRangeProof, FullPayloadProof, IntegrityTreeAlgorithm, IntegrityTreeRegistry,
    LeafRange, ProgressiveRangeProof, TreeBuildPlan, TreeDifferenceLimits, TreeDifferenceReport,
    TreeEnvelope, TreeLimits, TreePageCacheConfig, TreeReadPlan, corrupt,
    format::{decode_and_validate_header, decode_and_validate_header_bytes, digest_bytes},
    io_error, limit,
    proof::finish_difference_report,
};

pub struct TreeIndex {
    envelope: TreeEnvelope,
    plan: TreeReadPlan,
    nodes: NodeStore,
    algorithm: Arc<dyn IntegrityTreeAlgorithm>,
    config_digest: [u8; 32],
}

enum NodeStore {
    Resident(Vec<u8>),
    Paged(Mutex<PagedSidecar>),
}

trait ReadSeek: Read + Seek + Send {}
impl<T: Read + Seek + Send> ReadSeek for T {}

struct PagedSidecar {
    reader: Box<dyn ReadSeek>,
    sidecar_bytes: u64,
    page_bytes: usize,
    epoch: u64,
    slots: Vec<PageSlot>,
    page_digests: Vec<[u8; 32]>,
}

struct PageSlot {
    start: Option<u64>,
    valid_bytes: usize,
    last_used: u64,
    bytes: Vec<u8>,
}

impl fmt::Debug for TreeIndex {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TreeIndex")
            .field("envelope", &self.envelope)
            .field("plan", &self.plan)
            .field(
                "storage",
                &match &self.nodes {
                    NodeStore::Resident(_) => "resident",
                    NodeStore::Paged(_) => "paged",
                },
            )
            .finish_non_exhaustive()
    }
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
        Self::finish_open_owned(sidecar, envelope, registry, plan, None)
    }

    /// Opens a resident tree by taking ownership of an already bounded
    /// sidecar buffer. This avoids a second sidecar-sized allocation for
    /// transports that must first validate an exact response body.
    pub fn open_owned(
        sidecar: Vec<u8>,
        envelope: TreeEnvelope,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
    ) -> Result<Self> {
        Self::open_owned_bounded(sidecar, envelope, registry, limits, None)
    }

    /// Deadline-aware form of [`Self::open_owned`].
    pub fn open_owned_with_deadline(
        sidecar: Vec<u8>,
        envelope: TreeEnvelope,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
        deadline: Deadline,
    ) -> Result<Self> {
        Self::open_owned_bounded(sidecar, envelope, registry, limits, Some(deadline))
    }

    fn open_owned_bounded(
        sidecar: Vec<u8>,
        envelope: TreeEnvelope,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        check_deadline(deadline)?;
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
            || u64::try_from(sidecar.len()).ok() != Some(envelope.sidecar_bytes)
        {
            return Err(corrupt(
                "integrity owned sidecar shape differs from its canonical plan",
            ));
        }
        Self::finish_open_owned(sidecar, envelope, registry, plan, deadline)
    }

    fn finish_open_owned(
        sidecar: Vec<u8>,
        envelope: TreeEnvelope,
        registry: &IntegrityTreeRegistry,
        plan: TreeBuildPlan,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        check_deadline(deadline)?;
        if Digest::blake3(&sidecar) != envelope.sidecar_digest {
            return Err(corrupt("integrity sidecar digest differs"));
        }
        decode_and_validate_header(&sidecar, &envelope.descriptor, &plan)?;
        let algorithm = registry.resolve(envelope.descriptor.algorithm)?;
        let config_digest = plan.configuration.canonical_digest_bytes();
        let read_plan = TreeReadPlan::resident(&plan);
        let index = Self {
            envelope,
            plan: read_plan,
            nodes: NodeStore::Resident(sidecar),
            algorithm,
            config_digest,
        };
        index.verify_stored_tree(deadline)?;
        Ok(index)
    }

    pub fn open_paged<R: Read + Seek + Send + 'static>(
        reader: R,
        envelope: TreeEnvelope,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
        page_cache: TreePageCacheConfig,
    ) -> Result<Self> {
        Self::open_paged_bounded(reader, envelope, registry, limits, page_cache, None)
    }

    pub fn open_paged_with_deadline<R: Read + Seek + Send + 'static>(
        reader: R,
        envelope: TreeEnvelope,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
        page_cache: TreePageCacheConfig,
        deadline: Deadline,
    ) -> Result<Self> {
        Self::open_paged_bounded(
            reader,
            envelope,
            registry,
            limits,
            page_cache,
            Some(deadline),
        )
    }

    fn open_paged_bounded<R: Read + Seek + Send + 'static>(
        reader: R,
        envelope: TreeEnvelope,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
        page_cache: TreePageCacheConfig,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        envelope.validate()?;
        let configuration = crate::TreeConfiguration::new(
            envelope.descriptor.algorithm,
            envelope.descriptor.leaf_bytes,
            envelope.descriptor.algorithm_config.clone(),
        )?;
        let plan = TreeReadPlan::paged(
            envelope.descriptor.payload_bytes,
            configuration,
            registry,
            limits,
            page_cache,
        )?;
        require_envelope_shape(&envelope, &plan)?;
        let algorithm = registry.resolve(envelope.descriptor.algorithm)?;
        let config_digest = plan.configuration.canonical_digest_bytes();
        let (header, paged) = PagedSidecar::open(
            Box::new(reader),
            envelope.sidecar_bytes,
            page_cache,
            &envelope.sidecar_digest,
            plan.header_bytes,
            plan.page_count(),
            deadline,
        )?;
        decode_and_validate_header_bytes(&header, &envelope.descriptor, &plan)?;
        let index = Self {
            envelope,
            plan,
            nodes: NodeStore::Paged(Mutex::new(paged)),
            algorithm,
            config_digest,
        };
        index.verify_stored_tree(deadline)?;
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
        self.verify_range_bounded(payload, requested, maximum_read_bytes, None)
    }

    fn verify_range_bounded(
        &self,
        payload: &mut (impl Read + Seek),
        requested: Range<u64>,
        maximum_read_bytes: u64,
        deadline: Option<Deadline>,
    ) -> Result<AuthenticatedRangeProof> {
        check_deadline(deadline)?;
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
            check_deadline(deadline)?;
            let length = self.leaf_length(ordinal)?;
            payload
                .read_exact(&mut buffer[..length])
                .map_err(io_error)?;
            let actual = self
                .algorithm
                .hash_leaf(&self.config_digest, ordinal, &buffer[..length]);
            if actual != self.node(ordinal, deadline)? {
                return Err(corrupt(format!("integrity payload leaf {ordinal} differs")));
            }
        }
        check_deadline(deadline)?;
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
        self.verify_leaf_range_bounded(payload, leaves, maximum_read_bytes, None)
    }

    pub fn verify_leaf_range_with_deadline(
        &self,
        payload: &mut (impl Read + Seek),
        leaves: Range<u64>,
        maximum_read_bytes: u64,
        deadline: Deadline,
    ) -> Result<ProgressiveRangeProof> {
        self.verify_leaf_range_bounded(payload, leaves, maximum_read_bytes, Some(deadline))
    }

    fn verify_leaf_range_bounded(
        &self,
        payload: &mut (impl Read + Seek),
        leaves: Range<u64>,
        maximum_read_bytes: u64,
        deadline: Option<Deadline>,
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
        let proof = self.verify_range_bounded(payload, range, maximum_read_bytes, deadline)?;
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
        self.full_scrub_bounded(payload, None)
    }

    pub fn full_scrub_with_deadline(
        &self,
        payload: &mut (impl Read + Seek),
        deadline: Deadline,
    ) -> Result<FullPayloadProof> {
        self.full_scrub_bounded(payload, Some(deadline))
    }

    fn full_scrub_bounded(
        &self,
        payload: &mut (impl Read + Seek),
        deadline: Option<Deadline>,
    ) -> Result<FullPayloadProof> {
        check_deadline(deadline)?;
        self.require_payload_length(payload)?;
        payload.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let mut buffer = self.allocate_leaf_buffer()?;
        let mut file_hasher = blake3::Hasher::new();
        for ordinal in 0..self.plan.leaf_count {
            check_deadline(deadline)?;
            let length = self.leaf_length(ordinal)?;
            payload
                .read_exact(&mut buffer[..length])
                .map_err(io_error)?;
            file_hasher.update(&buffer[..length]);
            let actual = self
                .algorithm
                .hash_leaf(&self.config_digest, ordinal, &buffer[..length]);
            if actual != self.node(ordinal, deadline)? {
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
        let maximum_ranges = u64::try_from(maximum_ranges)
            .map_err(|_| limit("integrity difference range limit exceeds u64"))?;
        Ok(self
            .difference_report(
                other,
                TreeDifferenceLimits {
                    maximum_ranges,
                    maximum_compared_nodes: self.plan.node_count,
                },
            )?
            .ranges)
    }

    pub fn difference_report(
        &self,
        other: &Self,
        limits: TreeDifferenceLimits,
    ) -> Result<TreeDifferenceReport> {
        self.difference_report_bounded(other, limits, None)
    }

    pub fn difference_report_with_deadline(
        &self,
        other: &Self,
        limits: TreeDifferenceLimits,
        deadline: Deadline,
    ) -> Result<TreeDifferenceReport> {
        self.difference_report_bounded(other, limits, Some(deadline))
    }

    fn difference_report_bounded(
        &self,
        other: &Self,
        limits: TreeDifferenceLimits,
        deadline: Option<Deadline>,
    ) -> Result<TreeDifferenceReport> {
        let limits = limits.validate()?;
        check_deadline(deadline)?;
        if self.plan.configuration != other.plan.configuration
            || self.plan.payload_bytes != other.plan.payload_bytes
            || self.plan.leaf_count != other.plan.leaf_count
        {
            return Err(crate::invalid(
                "integrity trees require identical shape for leaf differences",
            ));
        }
        let mut ranges = Vec::new();
        let mut compared_nodes = 0_u64;
        let mut differing_leaves = 0_u64;
        if self.envelope.descriptor.root_digest != other.envelope.descriptor.root_digest {
            let root_level = self
                .plan
                .level_counts
                .len()
                .checked_sub(1)
                .ok_or_else(|| corrupt("integrity tree has no root level"))?;
            if root_level == 0 {
                add_differing_leaf(&mut ranges, 0, &mut differing_leaves, limits.maximum_ranges)?;
            } else {
                let mut stack = Vec::new();
                stack
                    .try_reserve_exact(self.plan.level_counts.len())
                    .map_err(|_| limit("integrity difference stack allocation failed"))?;
                push_children(&mut stack, &self.plan, root_level, 0)?;
                while let Some((level, ordinal)) = stack.pop() {
                    check_deadline(deadline)?;
                    if compared_nodes >= limits.maximum_compared_nodes {
                        return Err(limit(
                            "integrity difference node comparisons exceed their limit",
                        ));
                    }
                    let global_ordinal = self.plan.level_offsets[level]
                        .checked_add(ordinal)
                        .ok_or_else(|| limit("integrity difference node ordinal overflows"))?;
                    let left = self.node(global_ordinal, deadline)?;
                    let right = other.node(global_ordinal, deadline)?;
                    compared_nodes = compared_nodes
                        .checked_add(1)
                        .ok_or_else(|| limit("integrity difference comparisons overflow"))?;
                    if left == right {
                        continue;
                    }
                    if level == 0 {
                        add_differing_leaf(
                            &mut ranges,
                            ordinal,
                            &mut differing_leaves,
                            limits.maximum_ranges,
                        )?;
                    } else {
                        push_children(&mut stack, &self.plan, level, ordinal)?;
                    }
                }
            }
        }
        check_deadline(deadline)?;
        finish_difference_report(TreeDifferenceReport {
            format_version: crate::FORMAT_VERSION,
            algorithm: self.envelope.descriptor.algorithm,
            algorithm_config_digest: self.envelope.descriptor.algorithm_config_digest.clone(),
            leaf_bytes: self.envelope.descriptor.leaf_bytes,
            payload_bytes: self.plan.payload_bytes,
            leaf_count: self.plan.leaf_count,
            left_root_digest: self.envelope.descriptor.root_digest.clone(),
            right_root_digest: other.envelope.descriptor.root_digest.clone(),
            left_sidecar_digest: self.envelope.sidecar_digest.clone(),
            right_sidecar_digest: other.envelope.sidecar_digest.clone(),
            compared_nodes,
            differing_leaves,
            ranges,
            report_digest: Digest::blake3(b""),
        })
    }

    fn verify_stored_tree(&self, deadline: Option<Deadline>) -> Result<()> {
        for level in 1..self.plan.level_counts.len() {
            check_deadline(deadline)?;
            let child_offset = self.plan.level_offsets[level - 1];
            let child_count = self.plan.level_counts[level - 1];
            let parent_offset = self.plan.level_offsets[level];
            for ordinal in 0..self.plan.level_counts[level] {
                let relative_left = ordinal
                    .checked_mul(2)
                    .ok_or_else(|| limit("integrity stored child ordinal overflows"))?;
                let left = self.node(child_offset + relative_left, deadline)?;
                let right = if relative_left + 1 < child_count {
                    Some(self.node(child_offset + relative_left + 1, deadline)?)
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
                if expected != self.node(parent_offset + ordinal, deadline)? {
                    return Err(corrupt(format!(
                        "integrity stored parent differs at level {level} ordinal {ordinal}"
                    )));
                }
            }
        }
        if self.node(self.plan.node_count - 1, deadline)?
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

    fn node(&self, ordinal: u64, deadline: Option<Deadline>) -> Result<[u8; 32]> {
        let offset = self.plan.node_offset_bytes(ordinal)?;
        match &self.nodes {
            NodeStore::Resident(sidecar) => {
                let offset = usize::try_from(offset)
                    .map_err(|_| limit("integrity node offset exceeds usize"))?;
                let end = offset
                    .checked_add(32)
                    .ok_or_else(|| limit("integrity node end overflows"))?;
                sidecar
                    .get(offset..end)
                    .ok_or_else(|| corrupt("integrity node is truncated"))?
                    .try_into()
                    .map_err(|_| corrupt("integrity node width differs"))
            }
            NodeStore::Paged(sidecar) => sidecar
                .lock()
                .map_err(|_| corrupt("integrity paged sidecar cache lock is poisoned"))?
                .read_node(offset, deadline),
        }
    }
}

impl PagedSidecar {
    #[allow(clippy::too_many_arguments)]
    fn open(
        mut reader: Box<dyn ReadSeek>,
        sidecar_bytes: u64,
        config: TreePageCacheConfig,
        expected_digest: &Digest,
        header_bytes: u64,
        page_count: u64,
        deadline: Option<Deadline>,
    ) -> Result<(Vec<u8>, Self)> {
        check_deadline(deadline)?;
        let actual_bytes = reader.seek(SeekFrom::End(0)).map_err(io_error)?;
        if actual_bytes != sidecar_bytes {
            return Err(corrupt("integrity paged sidecar length differs"));
        }
        check_deadline(deadline)?;
        reader.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let header_length = usize::try_from(header_bytes)
            .map_err(|_| limit("integrity sidecar header exceeds usize"))?;
        let mut header = allocate_zeroed(header_length, "sidecar header")?;
        let mut page = allocate_zeroed(config.page_bytes, "sidecar cache page")?;
        let mut hasher = blake3::Hasher::new();
        let page_capacity = usize::try_from(page_count)
            .map_err(|_| limit("integrity sidecar page count exceeds usize"))?;
        let mut page_digests = Vec::new();
        page_digests
            .try_reserve_exact(page_capacity)
            .map_err(|_| limit("integrity sidecar page-digest allocation failed"))?;
        let mut remaining = sidecar_bytes;
        let mut offset = 0_u64;
        let mut last_start = 0_u64;
        let mut last_length = 0_usize;
        while remaining > 0 {
            check_deadline(deadline)?;
            let length = usize::try_from(remaining.min(config.page_bytes as u64))
                .map_err(|_| limit("integrity paged read length exceeds usize"))?;
            read_exact_retry(&mut reader, &mut page[..length], deadline)?;
            hasher.update(&page[..length]);
            page_digests.push(sidecar_page_digest(
                page_digests.len() as u64,
                &page[..length],
            ));
            if offset < header_bytes {
                let copy_end = offset
                    .checked_add(length as u64)
                    .ok_or_else(|| limit("integrity header capture offset overflows"))?
                    .min(header_bytes);
                let source_length = usize::try_from(copy_end - offset)
                    .map_err(|_| limit("integrity header capture length exceeds usize"))?;
                let destination = usize::try_from(offset)
                    .map_err(|_| limit("integrity header capture offset exceeds usize"))?;
                header[destination..destination + source_length]
                    .copy_from_slice(&page[..source_length]);
            }
            last_start = offset;
            last_length = length;
            offset = offset
                .checked_add(length as u64)
                .ok_or_else(|| limit("integrity paged sidecar offset overflows"))?;
            remaining -= length as u64;
        }
        if Digest::from_blake3_bytes(*hasher.finalize().as_bytes()) != *expected_digest {
            return Err(corrupt("integrity sidecar digest differs"));
        }
        if page_digests.len() != page_capacity {
            return Err(corrupt(
                "integrity sidecar page count differs from its read plan",
            ));
        }
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(config.slots)
            .map_err(|_| limit("integrity page-cache slot allocation failed"))?;
        slots.push(PageSlot {
            start: Some(last_start),
            valid_bytes: last_length,
            last_used: 1,
            bytes: page,
        });
        for _ in 1..config.slots {
            slots.push(PageSlot {
                start: None,
                valid_bytes: 0,
                last_used: 0,
                bytes: allocate_zeroed(config.page_bytes, "sidecar cache page")?,
            });
        }
        Ok((
            header,
            Self {
                reader,
                sidecar_bytes,
                page_bytes: config.page_bytes,
                epoch: 1,
                slots,
                page_digests,
            },
        ))
    }

    fn read_node(&mut self, offset: u64, deadline: Option<Deadline>) -> Result<[u8; 32]> {
        check_deadline(deadline)?;
        if !offset.is_multiple_of(32) {
            return Err(corrupt("integrity node offset is not digest-aligned"));
        }
        let end = offset
            .checked_add(32)
            .ok_or_else(|| limit("integrity paged node end overflows"))?;
        if end > self.sidecar_bytes {
            return Err(corrupt("integrity paged node is truncated"));
        }
        let page_bytes = self.page_bytes as u64;
        let page_start = offset - offset % page_bytes;
        let within = usize::try_from(offset - page_start)
            .map_err(|_| limit("integrity page-relative offset exceeds usize"))?;
        if within
            .checked_add(32)
            .is_none_or(|node_end| node_end > self.page_bytes)
        {
            return Err(corrupt("integrity node crosses a cache-page boundary"));
        }
        self.epoch = self
            .epoch
            .checked_add(1)
            .ok_or_else(|| limit("integrity page-cache epoch overflows"))?;
        let slot = if let Some(index) = self
            .slots
            .iter()
            .position(|slot| slot.start == Some(page_start))
        {
            index
        } else {
            let index = self
                .slots
                .iter()
                .enumerate()
                .min_by_key(|(_, slot)| (slot.start.is_some(), slot.last_used))
                .map(|(index, _)| index)
                .ok_or_else(|| corrupt("integrity page cache has no slots"))?;
            check_deadline(deadline)?;
            self.reader
                .seek(SeekFrom::Start(page_start))
                .map_err(io_error)?;
            let length = usize::try_from(
                self.sidecar_bytes
                    .checked_sub(page_start)
                    .ok_or_else(|| corrupt("integrity cache page starts after sidecar"))?
                    .min(page_bytes),
            )
            .map_err(|_| limit("integrity cache page length exceeds usize"))?;
            read_exact_retry(
                &mut self.reader,
                &mut self.slots[index].bytes[..length],
                deadline,
            )?;
            let page_ordinal = usize::try_from(page_start / page_bytes)
                .map_err(|_| limit("integrity sidecar page ordinal exceeds usize"))?;
            let expected = self
                .page_digests
                .get(page_ordinal)
                .ok_or_else(|| corrupt("integrity sidecar page digest is absent"))?;
            if sidecar_page_digest(page_ordinal as u64, &self.slots[index].bytes[..length])
                != *expected
            {
                return Err(corrupt("integrity sidecar cache page digest differs"));
            }
            self.slots[index].start = Some(page_start);
            self.slots[index].valid_bytes = length;
            index
        };
        let slot = &mut self.slots[slot];
        slot.last_used = self.epoch;
        let node_end = within + 32;
        if node_end > slot.valid_bytes {
            return Err(corrupt("integrity paged node exceeds its cache page"));
        }
        slot.bytes[within..node_end]
            .try_into()
            .map_err(|_| corrupt("integrity paged node width differs"))
    }
}

fn sidecar_page_digest(ordinal: u64, bytes: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-integrity-sidecar-cache-page-v1\0");
    hasher.update(&ordinal.to_be_bytes());
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
    *hasher.finalize().as_bytes()
}

fn require_envelope_shape(envelope: &TreeEnvelope, plan: &TreeReadPlan) -> Result<()> {
    if envelope.sidecar_bytes != plan.sidecar_bytes
        || envelope.descriptor.leaf_count != plan.leaf_count
        || envelope.descriptor.node_count != plan.node_count
        || envelope.descriptor.level_count != plan.level_counts.len() as u32
    {
        return Err(corrupt(
            "integrity envelope shape differs from its canonical plan",
        ));
    }
    Ok(())
}

fn allocate_zeroed(length: usize, label: &str) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit(format!("integrity {label} allocation failed")))?;
    bytes.resize(length, 0_u8);
    Ok(bytes)
}

fn read_exact_retry(
    reader: &mut impl Read,
    mut bytes: &mut [u8],
    deadline: Option<Deadline>,
) -> Result<()> {
    while !bytes.is_empty() {
        check_deadline(deadline)?;
        match reader.read(bytes) {
            Ok(0) => return Err(corrupt("integrity paged sidecar is truncated")),
            Ok(read) if read <= bytes.len() => bytes = &mut bytes[read..],
            Ok(_) => return Err(corrupt("integrity paged reader exceeded its buffer")),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(io_error(error)),
        }
    }
    Ok(())
}

fn check_deadline(deadline: Option<Deadline>) -> Result<()> {
    if let Some(deadline) = deadline {
        deadline.check()?;
    }
    Ok(())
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

fn add_differing_leaf(
    ranges: &mut Vec<LeafRange>,
    ordinal: u64,
    differing_leaves: &mut u64,
    maximum_ranges: u64,
) -> Result<()> {
    *differing_leaves = differing_leaves
        .checked_add(1)
        .ok_or_else(|| limit("integrity difference leaf count overflows"))?;
    if let Some(last) = ranges.last_mut()
        && last.end == ordinal
    {
        last.end = ordinal
            .checked_add(1)
            .ok_or_else(|| limit("integrity difference range end overflows"))?;
        return Ok(());
    }
    if u64::try_from(ranges.len())
        .map_err(|_| limit("integrity difference range count exceeds u64"))?
        >= maximum_ranges
    {
        return Err(limit("integrity difference range count exceeds its limit"));
    }
    ranges
        .try_reserve(1)
        .map_err(|_| limit("integrity difference range allocation failed"))?;
    ranges.push(LeafRange {
        first: ordinal,
        end: ordinal
            .checked_add(1)
            .ok_or_else(|| limit("integrity difference range end overflows"))?,
    });
    Ok(())
}

fn push_children(
    stack: &mut Vec<(usize, u64)>,
    plan: &TreeReadPlan,
    parent_level: usize,
    parent_ordinal: u64,
) -> Result<()> {
    let child_level = parent_level
        .checked_sub(1)
        .ok_or_else(|| corrupt("integrity leaf has no children"))?;
    let left = parent_ordinal
        .checked_mul(2)
        .ok_or_else(|| limit("integrity difference child ordinal overflows"))?;
    let right = left
        .checked_add(1)
        .ok_or_else(|| limit("integrity difference child ordinal overflows"))?;
    if right < plan.level_counts[child_level] {
        stack.push((child_level, right));
    }
    if left >= plan.level_counts[child_level] {
        return Err(corrupt("integrity difference child is outside its level"));
    }
    stack.push((child_level, left));
    Ok(())
}
