use cognivium_common::Result;

use crate::{IntegrityTreeRegistry, TreeConfiguration, invalid, limit};

pub const FORMAT_VERSION: u16 = 1;
pub const MINIMUM_LEAF_BYTES: u32 = 64 * 1024;
pub const MAXIMUM_LEAF_BYTES: u32 = 64 * 1024 * 1024;
pub(crate) const DIGEST_BYTES: u64 = 32;
pub(crate) const HEADER_PREFIX_BYTES: u64 = 192;
pub(crate) const LEVEL_DESCRIPTOR_BYTES: u64 = 16;
pub(crate) const HEADER_ALIGNMENT: u64 = 64;
const MAXIMUM_LEVELS: usize = 64;
const STRUCTURAL_MEMORY_BYTES: u64 = 4096;
pub(crate) const EXTERNAL_READ_BUFFER_BYTES: usize = 64 * 1024;
pub(crate) const EXTERNAL_WRITE_BUFFER_BYTES: usize = 64 * 1024;
const CACHE_SLOT_MEMORY_BYTES: u64 = 64;
const MINIMUM_CACHE_PAGE_BYTES: usize = 4 * 1024;
const MAXIMUM_CACHE_PAGE_BYTES: usize = 1024 * 1024;
const MAXIMUM_CACHE_SLOTS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TreePageCacheConfig {
    pub page_bytes: usize,
    pub slots: usize,
}

impl Default for TreePageCacheConfig {
    fn default() -> Self {
        Self {
            page_bytes: 64 * 1024,
            slots: 2,
        }
    }
}

impl TreePageCacheConfig {
    pub fn validate(self) -> Result<Self> {
        if !(MINIMUM_CACHE_PAGE_BYTES..=MAXIMUM_CACHE_PAGE_BYTES).contains(&self.page_bytes)
            || !self.page_bytes.is_power_of_two()
            || !self.page_bytes.is_multiple_of(DIGEST_BYTES as usize)
            || !(2..=MAXIMUM_CACHE_SLOTS).contains(&self.slots)
        {
            return Err(invalid(
                "integrity tree page-cache configuration is invalid",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TreeLimits {
    pub maximum_payload_bytes: u64,
    pub maximum_sidecar_bytes: u64,
    pub maximum_resident_bytes: usize,
}

impl Default for TreeLimits {
    fn default() -> Self {
        Self {
            maximum_payload_bytes: 256 * 1024 * 1024 * 1024 * 1024,
            maximum_sidecar_bytes: 64 * 1024 * 1024,
            maximum_resident_bytes: 128 * 1024 * 1024,
        }
    }
}

impl TreeLimits {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_payload_bytes == 0
            || self.maximum_sidecar_bytes < HEADER_PREFIX_BYTES
            || self.maximum_resident_bytes == 0
            || self.maximum_resident_bytes > isize::MAX as usize
        {
            return Err(invalid("integrity tree limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeBuildPlan {
    pub(crate) configuration: TreeConfiguration,
    pub(crate) payload_bytes: u64,
    pub(crate) leaf_count: u64,
    pub(crate) node_count: u64,
    pub(crate) level_counts: Vec<u64>,
    pub(crate) level_offsets: Vec<u64>,
    pub(crate) header_bytes: u64,
    pub(crate) sidecar_bytes: u64,
    pub(crate) resident_bytes: usize,
    pub(crate) algorithm_session_bytes: usize,
}

/// Checked, fixed-memory plan for a sequential, level-spilled tree build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeExternalBuildPlan {
    pub(crate) configuration: TreeConfiguration,
    pub(crate) payload_bytes: u64,
    pub(crate) leaf_count: u64,
    pub(crate) node_count: u64,
    pub(crate) level_counts: Vec<u64>,
    pub(crate) level_offsets: Vec<u64>,
    pub(crate) header_bytes: u64,
    pub(crate) sidecar_bytes: u64,
    pub(crate) resident_bytes: usize,
    pub(crate) algorithm_session_bytes: usize,
    pub(crate) level_scratch_bytes: Vec<u64>,
    pub(crate) scratch_peak_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeReadPlan {
    pub(crate) configuration: TreeConfiguration,
    pub(crate) payload_bytes: u64,
    pub(crate) leaf_count: u64,
    pub(crate) node_count: u64,
    pub(crate) level_counts: Vec<u64>,
    pub(crate) level_offsets: Vec<u64>,
    pub(crate) header_bytes: u64,
    pub(crate) sidecar_bytes: u64,
    pub(crate) resident_bytes: usize,
    pub(crate) page_cache: Option<TreePageCacheConfig>,
    pub(crate) page_count: u64,
}

/// Algorithm-independent, canonical persistent shape for one integrity tree.
///
/// Manifest readers use this plan to reject malformed counts and offsets even
/// when the referenced algorithm is supplied by a runtime extension registry.
/// Executing a build or proof still requires [`TreeBuildPlan`], which resolves
/// the algorithm and accounts for its session memory before payload I/O.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeShapePlan {
    payload_bytes: u64,
    leaf_count: u64,
    node_count: u64,
    level_counts: Vec<u64>,
    level_offsets: Vec<u64>,
    header_bytes: u64,
    sidecar_bytes: u64,
}

impl TreeShapePlan {
    pub fn new(
        payload_bytes: u64,
        configuration: &TreeConfiguration,
        limits: TreeLimits,
    ) -> Result<Self> {
        configuration.validate()?;
        let limits = limits.validate()?;
        if payload_bytes > limits.maximum_payload_bytes {
            return Err(limit("integrity payload exceeds its configured limit"));
        }

        let leaf_bytes = u64::from(configuration.leaf_bytes);
        let leaf_count = if payload_bytes == 0 {
            1
        } else {
            payload_bytes
                .checked_add(leaf_bytes - 1)
                .ok_or_else(|| limit("integrity leaf count overflows"))?
                / leaf_bytes
        };
        let mut level_counts = vec![leaf_count];
        while *level_counts.last().expect("leaf level exists") > 1 {
            if level_counts.len() >= MAXIMUM_LEVELS {
                return Err(limit("integrity tree level count exceeds format limit"));
            }
            let previous = *level_counts.last().expect("level exists");
            level_counts.push(
                previous
                    .checked_add(1)
                    .ok_or_else(|| limit("integrity parent count overflows"))?
                    / 2,
            );
        }
        let mut level_offsets = Vec::with_capacity(level_counts.len());
        let mut node_count = 0_u64;
        for count in &level_counts {
            level_offsets.push(node_count);
            node_count = node_count
                .checked_add(*count)
                .ok_or_else(|| limit("integrity node count overflows"))?;
        }
        let config_bytes = u64::try_from(configuration.algorithm_config.len())
            .map_err(|_| limit("integrity configuration length exceeds u64"))?;
        let levels_bytes = u64::try_from(level_counts.len())
            .map_err(|_| limit("integrity level count exceeds u64"))?
            .checked_mul(LEVEL_DESCRIPTOR_BYTES)
            .ok_or_else(|| limit("integrity level directory overflows"))?;
        let unaligned_header = HEADER_PREFIX_BYTES
            .checked_add(config_bytes)
            .and_then(|value| value.checked_add(levels_bytes))
            .ok_or_else(|| limit("integrity header bytes overflow"))?;
        let header_bytes = align_up(unaligned_header, HEADER_ALIGNMENT)?;
        let node_bytes = node_count
            .checked_mul(DIGEST_BYTES)
            .ok_or_else(|| limit("integrity node bytes overflow"))?;
        let sidecar_bytes = header_bytes
            .checked_add(node_bytes)
            .ok_or_else(|| limit("integrity sidecar bytes overflow"))?;
        if sidecar_bytes > limits.maximum_sidecar_bytes {
            return Err(limit("integrity sidecar exceeds its configured limit"));
        }
        Ok(Self {
            payload_bytes,
            leaf_count,
            node_count,
            level_counts,
            level_offsets,
            header_bytes,
            sidecar_bytes,
        })
    }

    pub fn payload_bytes(&self) -> u64 {
        self.payload_bytes
    }

    pub fn leaf_count(&self) -> u64 {
        self.leaf_count
    }

    pub fn node_count(&self) -> u64 {
        self.node_count
    }

    pub fn level_counts(&self) -> &[u64] {
        &self.level_counts
    }

    pub fn header_bytes(&self) -> u64 {
        self.header_bytes
    }

    pub fn sidecar_bytes(&self) -> u64 {
        self.sidecar_bytes
    }
}

impl TreeBuildPlan {
    pub fn new(
        payload_bytes: u64,
        configuration: TreeConfiguration,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
    ) -> Result<Self> {
        let limits = limits.validate()?;
        let shape = TreeShapePlan::new(payload_bytes, &configuration, limits)?;
        let algorithm = registry.require(configuration.algorithm)?;
        algorithm.validate_config(&configuration.algorithm_config)?;
        let algorithm_session_bytes = algorithm.session_memory_bound(
            configuration.leaf_bytes as usize,
            &configuration.algorithm_config,
        )?;
        if algorithm_session_bytes == 0 || algorithm_session_bytes > isize::MAX as usize {
            return Err(invalid(
                "integrity algorithm session memory bound is invalid",
            ));
        }
        let config_bytes = u64::try_from(configuration.algorithm_config.len())
            .map_err(|_| limit("integrity configuration length exceeds u64"))?;
        let level_memory = u64::try_from(shape.level_counts.len())
            .map_err(|_| limit("integrity level count exceeds u64"))?
            .checked_mul(16)
            .ok_or_else(|| limit("integrity level memory overflows"))?;
        let resident_u64 = shape
            .sidecar_bytes
            .checked_add(u64::from(configuration.leaf_bytes))
            .and_then(|value| value.checked_add(algorithm_session_bytes as u64))
            .and_then(|value| value.checked_add(config_bytes))
            .and_then(|value| value.checked_add(level_memory))
            .and_then(|value| value.checked_add(STRUCTURAL_MEMORY_BYTES))
            .ok_or_else(|| limit("integrity resident memory overflows"))?;
        let resident_bytes = usize::try_from(resident_u64)
            .map_err(|_| limit("integrity resident memory exceeds usize"))?;
        if resident_bytes > limits.maximum_resident_bytes {
            return Err(limit(
                "integrity build exceeds its configured resident-memory limit",
            ));
        }
        Ok(Self {
            configuration,
            payload_bytes: shape.payload_bytes,
            leaf_count: shape.leaf_count,
            node_count: shape.node_count,
            level_counts: shape.level_counts,
            level_offsets: shape.level_offsets,
            header_bytes: shape.header_bytes,
            sidecar_bytes: shape.sidecar_bytes,
            resident_bytes,
            algorithm_session_bytes,
        })
    }

    pub fn configuration(&self) -> &TreeConfiguration {
        &self.configuration
    }

    pub fn payload_bytes(&self) -> u64 {
        self.payload_bytes
    }

    pub fn leaf_count(&self) -> u64 {
        self.leaf_count
    }

    pub fn node_count(&self) -> u64 {
        self.node_count
    }

    pub fn level_counts(&self) -> &[u64] {
        &self.level_counts
    }

    pub fn header_bytes(&self) -> u64 {
        self.header_bytes
    }

    pub fn sidecar_bytes(&self) -> u64 {
        self.sidecar_bytes
    }

    pub fn resident_bytes(&self) -> usize {
        self.resident_bytes
    }

    pub fn algorithm_session_bytes(&self) -> usize {
        self.algorithm_session_bytes
    }

    pub(crate) fn node_offset_bytes(&self, ordinal: u64) -> Result<u64> {
        if ordinal >= self.node_count {
            return Err(crate::corrupt("integrity node ordinal is outside the tree"));
        }
        self.header_bytes
            .checked_add(
                ordinal
                    .checked_mul(DIGEST_BYTES)
                    .ok_or_else(|| limit("integrity node offset overflows"))?,
            )
            .ok_or_else(|| limit("integrity node offset overflows"))
    }
}

impl TreeExternalBuildPlan {
    pub fn new(
        payload_bytes: u64,
        configuration: TreeConfiguration,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
    ) -> Result<Self> {
        let limits = limits.validate()?;
        let shape = TreeShapePlan::new(payload_bytes, &configuration, limits)?;
        let algorithm = registry.require(configuration.algorithm)?;
        algorithm.validate_config(&configuration.algorithm_config)?;
        let algorithm_session_bytes = algorithm.session_memory_bound(
            configuration.leaf_bytes as usize,
            &configuration.algorithm_config,
        )?;
        if algorithm_session_bytes == 0 || algorithm_session_bytes > isize::MAX as usize {
            return Err(invalid(
                "integrity algorithm session memory bound is invalid",
            ));
        }
        let buffers = u64::try_from(EXTERNAL_READ_BUFFER_BYTES)
            .ok()
            .and_then(|value| value.checked_add(u64::try_from(EXTERNAL_WRITE_BUFFER_BYTES).ok()?))
            .ok_or_else(|| limit("integrity external buffer memory overflows"))?;
        let resident_u64 = u64::from(configuration.leaf_bytes)
            .checked_add(buffers)
            .and_then(|value| value.checked_add(shape.header_bytes))
            .and_then(|value| value.checked_add(algorithm_session_bytes as u64))
            .and_then(|value| value.checked_add(STRUCTURAL_MEMORY_BYTES))
            .ok_or_else(|| limit("integrity external-build memory overflows"))?;
        let resident_bytes = usize::try_from(resident_u64)
            .map_err(|_| limit("integrity external-build memory exceeds usize"))?;
        if resident_bytes > limits.maximum_resident_bytes {
            return Err(limit(
                "integrity external build exceeds its configured resident-memory limit",
            ));
        }
        let mut level_scratch_bytes = Vec::new();
        level_scratch_bytes
            .try_reserve_exact(shape.level_counts.len())
            .map_err(|_| limit("integrity scratch-level plan allocation failed"))?;
        let mut scratch_peak_bytes = 0_u64;
        for count in &shape.level_counts {
            let bytes = count
                .checked_mul(DIGEST_BYTES)
                .ok_or_else(|| limit("integrity scratch-level bytes overflow"))?;
            scratch_peak_bytes = scratch_peak_bytes
                .checked_add(bytes)
                .ok_or_else(|| limit("integrity scratch peak overflows"))?;
            level_scratch_bytes.push(bytes);
        }
        if scratch_peak_bytes
            != shape
                .sidecar_bytes
                .checked_sub(shape.header_bytes)
                .ok_or_else(|| limit("integrity scratch bytes underflow"))?
        {
            return Err(limit("integrity scratch plan differs from tree shape"));
        }
        Ok(Self {
            configuration,
            payload_bytes: shape.payload_bytes,
            leaf_count: shape.leaf_count,
            node_count: shape.node_count,
            level_counts: shape.level_counts,
            level_offsets: shape.level_offsets,
            header_bytes: shape.header_bytes,
            sidecar_bytes: shape.sidecar_bytes,
            resident_bytes,
            algorithm_session_bytes,
            level_scratch_bytes,
            scratch_peak_bytes,
        })
    }

    pub fn configuration(&self) -> &TreeConfiguration {
        &self.configuration
    }

    pub fn payload_bytes(&self) -> u64 {
        self.payload_bytes
    }

    pub fn leaf_count(&self) -> u64 {
        self.leaf_count
    }

    pub fn node_count(&self) -> u64 {
        self.node_count
    }

    pub fn level_counts(&self) -> &[u64] {
        &self.level_counts
    }

    pub fn level_scratch_bytes(&self) -> &[u64] {
        &self.level_scratch_bytes
    }

    pub fn scratch_peak_bytes(&self) -> u64 {
        self.scratch_peak_bytes
    }

    pub fn scratch_file_count(&self) -> usize {
        self.level_scratch_bytes.len()
    }

    pub fn header_bytes(&self) -> u64 {
        self.header_bytes
    }

    pub fn sidecar_bytes(&self) -> u64 {
        self.sidecar_bytes
    }

    pub fn resident_bytes(&self) -> usize {
        self.resident_bytes
    }

    pub fn algorithm_session_bytes(&self) -> usize {
        self.algorithm_session_bytes
    }

    pub(crate) fn node_offset_bytes(&self, ordinal: u64) -> Result<u64> {
        if ordinal >= self.node_count {
            return Err(crate::corrupt("integrity node ordinal is outside the tree"));
        }
        self.header_bytes
            .checked_add(
                ordinal
                    .checked_mul(DIGEST_BYTES)
                    .ok_or_else(|| limit("integrity node offset overflows"))?,
            )
            .ok_or_else(|| limit("integrity node offset overflows"))
    }
}

impl TreeReadPlan {
    pub fn paged(
        payload_bytes: u64,
        configuration: TreeConfiguration,
        registry: &IntegrityTreeRegistry,
        limits: TreeLimits,
        page_cache: TreePageCacheConfig,
    ) -> Result<Self> {
        let limits = limits.validate()?;
        let page_cache = page_cache.validate()?;
        let shape = TreeShapePlan::new(payload_bytes, &configuration, limits)?;
        let algorithm = registry.require(configuration.algorithm)?;
        algorithm.validate_config(&configuration.algorithm_config)?;
        let algorithm_session_bytes = algorithm.session_memory_bound(
            configuration.leaf_bytes as usize,
            &configuration.algorithm_config,
        )?;
        if algorithm_session_bytes == 0 || algorithm_session_bytes > isize::MAX as usize {
            return Err(invalid(
                "integrity algorithm session memory bound is invalid",
            ));
        }
        let config_bytes = u64::try_from(configuration.algorithm_config.len())
            .map_err(|_| limit("integrity configuration length exceeds u64"))?;
        let level_memory = u64::try_from(shape.level_counts.len())
            .map_err(|_| limit("integrity level count exceeds u64"))?
            .checked_mul(16)
            .ok_or_else(|| limit("integrity level memory overflows"))?;
        let cache_bytes = u64::try_from(page_cache.page_bytes)
            .ok()
            .and_then(|bytes| bytes.checked_add(CACHE_SLOT_MEMORY_BYTES))
            .and_then(|bytes| bytes.checked_mul(page_cache.slots as u64))
            .ok_or_else(|| limit("integrity page-cache memory overflows"))?;
        let page_bytes = u64::try_from(page_cache.page_bytes)
            .map_err(|_| limit("integrity page-cache width exceeds u64"))?;
        let page_count = shape
            .sidecar_bytes
            .checked_add(page_bytes - 1)
            .ok_or_else(|| limit("integrity sidecar page count overflows"))?
            / page_bytes;
        let page_digest_bytes = page_count
            .checked_mul(DIGEST_BYTES)
            .ok_or_else(|| limit("integrity sidecar page-digest memory overflows"))?;
        let resident_u64 = shape
            .header_bytes
            .checked_add(u64::from(configuration.leaf_bytes))
            .and_then(|value| value.checked_add(algorithm_session_bytes as u64))
            .and_then(|value| value.checked_add(config_bytes))
            .and_then(|value| value.checked_add(level_memory))
            .and_then(|value| value.checked_add(cache_bytes))
            .and_then(|value| value.checked_add(page_digest_bytes))
            .and_then(|value| value.checked_add(STRUCTURAL_MEMORY_BYTES))
            .ok_or_else(|| limit("integrity paged-reader memory overflows"))?;
        let resident_bytes = usize::try_from(resident_u64)
            .map_err(|_| limit("integrity paged-reader memory exceeds usize"))?;
        if resident_bytes > limits.maximum_resident_bytes {
            return Err(limit(
                "integrity paged reader exceeds its configured resident-memory limit",
            ));
        }
        Ok(Self {
            configuration,
            payload_bytes: shape.payload_bytes,
            leaf_count: shape.leaf_count,
            node_count: shape.node_count,
            level_counts: shape.level_counts,
            level_offsets: shape.level_offsets,
            header_bytes: shape.header_bytes,
            sidecar_bytes: shape.sidecar_bytes,
            resident_bytes,
            page_cache: Some(page_cache),
            page_count,
        })
    }

    pub(crate) fn resident(plan: &TreeBuildPlan) -> Self {
        Self {
            configuration: plan.configuration.clone(),
            payload_bytes: plan.payload_bytes,
            leaf_count: plan.leaf_count,
            node_count: plan.node_count,
            level_counts: plan.level_counts.clone(),
            level_offsets: plan.level_offsets.clone(),
            header_bytes: plan.header_bytes,
            sidecar_bytes: plan.sidecar_bytes,
            resident_bytes: plan.resident_bytes,
            page_cache: None,
            page_count: 0,
        }
    }

    pub fn resident_bytes(&self) -> usize {
        self.resident_bytes
    }

    pub fn sidecar_bytes(&self) -> u64 {
        self.sidecar_bytes
    }

    pub fn leaf_count(&self) -> u64 {
        self.leaf_count
    }

    pub fn node_count(&self) -> u64 {
        self.node_count
    }

    pub fn level_counts(&self) -> &[u64] {
        &self.level_counts
    }

    pub(crate) fn page_count(&self) -> u64 {
        self.page_count
    }

    pub(crate) fn node_offset_bytes(&self, ordinal: u64) -> Result<u64> {
        if ordinal >= self.node_count {
            return Err(crate::corrupt("integrity node ordinal is outside the tree"));
        }
        self.header_bytes
            .checked_add(
                ordinal
                    .checked_mul(DIGEST_BYTES)
                    .ok_or_else(|| limit("integrity node offset overflows"))?,
            )
            .ok_or_else(|| limit("integrity node offset overflows"))
    }
}

pub(crate) trait TreePlanView {
    fn configuration(&self) -> &TreeConfiguration;
    fn payload_bytes(&self) -> u64;
    fn leaf_count(&self) -> u64;
    fn node_count(&self) -> u64;
    fn level_counts(&self) -> &[u64];
    fn level_offsets(&self) -> &[u64];
    fn header_bytes(&self) -> u64;
    fn sidecar_bytes(&self) -> u64;
    fn node_offset_bytes(&self, ordinal: u64) -> Result<u64>;
}

macro_rules! impl_plan_view {
    ($plan:ty) => {
        impl TreePlanView for $plan {
            fn configuration(&self) -> &TreeConfiguration {
                &self.configuration
            }
            fn payload_bytes(&self) -> u64 {
                self.payload_bytes
            }
            fn leaf_count(&self) -> u64 {
                self.leaf_count
            }
            fn node_count(&self) -> u64 {
                self.node_count
            }
            fn level_counts(&self) -> &[u64] {
                &self.level_counts
            }
            fn level_offsets(&self) -> &[u64] {
                &self.level_offsets
            }
            fn header_bytes(&self) -> u64 {
                self.header_bytes
            }
            fn sidecar_bytes(&self) -> u64 {
                self.sidecar_bytes
            }
            fn node_offset_bytes(&self, ordinal: u64) -> Result<u64> {
                self.node_offset_bytes(ordinal)
            }
        }
    };
}

impl_plan_view!(TreeBuildPlan);
impl_plan_view!(TreeExternalBuildPlan);
impl_plan_view!(TreeReadPlan);

fn align_up(value: u64, alignment: u64) -> Result<u64> {
    let remainder = value % alignment;
    if remainder == 0 {
        Ok(value)
    } else {
        value
            .checked_add(alignment - remainder)
            .ok_or_else(|| limit("integrity header alignment overflows"))
    }
}
