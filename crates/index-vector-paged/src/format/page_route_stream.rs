use std::io::Write;

use cognivium_common::{Result, StableError, checksum};

use crate::model::RouteLocation;

use super::bytes::tenant_digest;
use super::data::PageFence;
use super::page_route::{
    EncodedRouteNode, RouteChild, decode_route_node, encode_internal_node, encode_leaf_node,
};
use super::page_route_file::{MAX_ROUTE_HEIGHT, PageRouteSummary};
use super::{corrupt, limit};

const FILE_HEADER_BYTES: u64 = 128;
const LOCATION_DIGEST_DOMAIN: &[u8] = b"cognivium.vector.route-layout.locations.v1";

pub(crate) fn route_location_digest() -> blake3::Hasher {
    let mut digest = blake3::Hasher::new();
    digest.update(LOCATION_DIGEST_DOMAIN);
    digest
}

pub(crate) fn update_route_location_digest(
    digest: &mut blake3::Hasher,
    tenant: &str,
    location: RouteLocation,
) -> Result<()> {
    let tenant_bytes = u32::try_from(tenant.len())
        .map_err(|_| limit("tenant length exceeds route location digest format"))?;
    digest.update(&tenant_bytes.to_le_bytes());
    digest.update(tenant.as_bytes());
    digest.update(&location.route_start.to_le_bytes());
    digest.update(&location.route_end.to_le_bytes());
    digest.update(&location.root_offset.to_le_bytes());
    digest.update(&location.root_bytes.to_le_bytes());
    digest.update(&location.height.to_le_bytes());
    digest.update(&location.leaf_count.to_le_bytes());
    digest.update(&location.entry_count.to_le_bytes());
    Ok(())
}

/// Writes a tenant-local route forest in bounded post-order. At most one
/// unfinished node per tree level and one encoded node are resident.
pub(crate) struct RouteStreamWriter<'a> {
    output: &'a mut dyn Write,
    maximum_node_bytes: usize,
    offset: u64,
    summary: PageRouteSummary,
    tenant: Option<TenantState>,
    previous_tenant: Option<([u8; 32], String)>,
}

struct TenantState {
    name: String,
    digest: [u8; 32],
    route_start: u64,
    pending_leaf: Vec<PageFence>,
    levels: Vec<Vec<RouteChild>>,
    previous_fence: Option<PageFence>,
    leaf_count: u32,
    entry_count: u32,
}

impl std::fmt::Debug for RouteStreamWriter<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RouteStreamWriter")
            .field("maximum_node_bytes", &self.maximum_node_bytes)
            .field("offset", &self.offset)
            .field("summary", &self.summary)
            .field("tenant_open", &self.tenant.is_some())
            .finish()
    }
}

impl<'a> RouteStreamWriter<'a> {
    pub(crate) fn new(output: &'a mut dyn Write, maximum_node_bytes: usize) -> Result<Self> {
        if !(16 * 1024..=4 * 1024 * 1024).contains(&maximum_node_bytes) {
            return Err(limit(
                "route node byte limit is outside the supported range",
            ));
        }
        Ok(Self {
            output,
            maximum_node_bytes,
            offset: FILE_HEADER_BYTES,
            summary: PageRouteSummary {
                file_bytes: FILE_HEADER_BYTES,
                ..PageRouteSummary::default()
            },
            tenant: None,
            previous_tenant: None,
        })
    }

    pub(crate) fn push(&mut self, tenant: &str, fence: PageFence) -> Result<()> {
        if self.tenant.is_none() {
            self.begin_tenant(tenant)?;
        }
        let state = self
            .tenant
            .as_mut()
            .ok_or_else(|| corrupt("route stream tenant state is missing"))?;
        if state.name != tenant || fence.tenant_digest != state.digest {
            return Err(corrupt("route stream fence tenant binding is invalid"));
        }
        if let Some(previous) = &state.previous_fence {
            let previous_end = previous
                .data_offset
                .checked_add(u64::from(previous.data_bytes))
                .ok_or_else(|| corrupt("route stream data page range overflows"))?;
            if previous.last_resource >= fence.first_resource || previous_end != fence.data_offset {
                return Err(corrupt(
                    "route stream page fences are unordered or noncontiguous",
                ));
            }
        }
        state.pending_leaf.push(fence.clone());
        match encode_leaf_node(
            state.digest,
            &state.pending_leaf,
            0,
            self.maximum_node_bytes,
        ) {
            Ok(_) => {}
            Err(error) if error.code == "PAGED_VECTOR_LIMIT" && state.pending_leaf.len() > 1 => {
                let overflow = state
                    .pending_leaf
                    .pop()
                    .ok_or_else(|| corrupt("route stream leaf overflow is missing"))?;
                self.flush_leaf()?;
                self.tenant_mut()?.pending_leaf.push(overflow);
                self.validate_pending_leaf()?;
            }
            Err(error) => return Err(error),
        }
        let state = self.tenant_mut()?;
        state.previous_fence = Some(fence);
        state.entry_count = state
            .entry_count
            .checked_add(1)
            .ok_or_else(|| limit("tenant route entry count exceeds u32"))?;
        Ok(())
    }

    pub(crate) fn finish_tenant(&mut self, tenant: &str) -> Result<RouteLocation> {
        if self.tenant.as_ref().map(|state| state.name.as_str()) != Some(tenant) {
            return Err(corrupt("route stream finished the wrong tenant"));
        }
        self.flush_leaf()?;
        while self.pending_child_count()? > 1 {
            let level = self
                .tenant_ref()?
                .levels
                .iter()
                .position(|entries| !entries.is_empty())
                .ok_or_else(|| corrupt("route stream lost its root candidates"))?;
            self.collapse_level(level)?;
        }
        let mut state = self
            .tenant
            .take()
            .ok_or_else(|| corrupt("route stream tenant state is missing"))?;
        let root = state
            .levels
            .iter_mut()
            .find_map(Vec::pop)
            .ok_or_else(|| corrupt("route stream tenant has no root"))?;
        if state.levels.iter().any(|entries| !entries.is_empty()) {
            return Err(corrupt("route stream tenant retained multiple roots"));
        }
        let height = root
            .child_level
            .checked_add(1)
            .filter(|height| *height <= MAX_ROUTE_HEIGHT)
            .ok_or_else(|| limit("tenant route tree exceeds maximum height"))?;
        let location = RouteLocation {
            route_start: state.route_start,
            route_end: self.offset,
            root_offset: root.child_offset,
            root_bytes: root.child_bytes,
            height,
            leaf_count: state.leaf_count,
            entry_count: state.entry_count,
        };
        self.summary.tenant_count = self
            .summary
            .tenant_count
            .checked_add(1)
            .ok_or_else(|| limit("route tenant count overflows"))?;
        self.summary.entry_count = self
            .summary
            .entry_count
            .checked_add(u64::from(state.entry_count))
            .ok_or_else(|| limit("route entry total overflows"))?;
        self.summary.maximum_height = self.summary.maximum_height.max(height);
        self.previous_tenant = Some((state.digest, state.name));
        Ok(location)
    }

    pub(crate) fn finish(mut self) -> Result<PageRouteSummary> {
        if self.tenant.is_some() {
            return Err(corrupt("route stream ended with an unfinished tenant"));
        }
        self.summary.file_bytes = self.offset;
        Ok(self.summary)
    }

    fn begin_tenant(&mut self, tenant: &str) -> Result<()> {
        let digest = tenant_digest(tenant);
        if self.previous_tenant.as_ref().is_some_and(|previous| {
            previous
                .0
                .cmp(&digest)
                .then_with(|| previous.1.as_str().cmp(tenant))
                != std::cmp::Ordering::Less
        }) {
            return Err(corrupt("route stream tenants are not strictly ordered"));
        }
        self.tenant = Some(TenantState {
            name: tenant.to_owned(),
            digest,
            route_start: self.offset,
            pending_leaf: Vec::new(),
            levels: Vec::new(),
            previous_fence: None,
            leaf_count: 0,
            entry_count: 0,
        });
        Ok(())
    }

    fn flush_leaf(&mut self) -> Result<()> {
        let (digest, entries) = {
            let state = self.tenant_mut()?;
            (state.digest, std::mem::take(&mut state.pending_leaf))
        };
        if entries.is_empty() {
            return Ok(());
        }
        let encoded = encode_leaf_node(digest, &entries, 0, self.maximum_node_bytes)?;
        let child = self.write_node(digest, encoded)?;
        let state = self.tenant_mut()?;
        state.leaf_count = state
            .leaf_count
            .checked_add(1)
            .ok_or_else(|| limit("tenant route leaf count exceeds u32"))?;
        self.summary.leaf_count = self
            .summary
            .leaf_count
            .checked_add(1)
            .ok_or_else(|| limit("route leaf total overflows"))?;
        self.push_child(child)
    }

    fn push_child(&mut self, child: RouteChild) -> Result<()> {
        let index = child.child_level as usize;
        if index >= MAX_ROUTE_HEIGHT as usize {
            return Err(limit("tenant route tree exceeds maximum height"));
        }
        let state = self.tenant_mut()?;
        if state.levels.len() <= index {
            state.levels.resize_with(index + 1, Vec::new);
        }
        state.levels[index].push(child);
        let (digest, overflows) = {
            let state = self.tenant_ref()?;
            let entries = &state.levels[index];
            let overflows = match encode_internal_node(
                state.digest,
                u16::try_from(index + 1).map_err(|_| limit("route tree level exceeds u16"))?,
                entries,
                self.maximum_node_bytes,
            ) {
                Ok(_) => false,
                Err(error) if error.code == "PAGED_VECTOR_LIMIT" && entries.len() > 1 => true,
                Err(error) => return Err(error),
            };
            (state.digest, overflows)
        };
        if overflows {
            let overflow = self.tenant_mut()?.levels[index]
                .pop()
                .ok_or_else(|| corrupt("route child overflow is missing"))?;
            let entries = std::mem::take(&mut self.tenant_mut()?.levels[index]);
            let level =
                u16::try_from(index + 1).map_err(|_| limit("route tree level exceeds u16"))?;
            let encoded = encode_internal_node(digest, level, &entries, self.maximum_node_bytes)?;
            let parent = self.write_node(digest, encoded)?;
            self.push_child(parent)?;
            self.tenant_mut()?.levels[index].push(overflow);
            self.validate_level(index)?;
        }
        Ok(())
    }

    fn collapse_level(&mut self, index: usize) -> Result<()> {
        let (digest, entries) = {
            let state = self.tenant_mut()?;
            (state.digest, std::mem::take(&mut state.levels[index]))
        };
        if entries.is_empty() {
            return Err(corrupt("cannot collapse an empty route level"));
        }
        let level = u16::try_from(index + 1).map_err(|_| limit("route tree level exceeds u16"))?;
        if level >= MAX_ROUTE_HEIGHT {
            return Err(limit("tenant route tree exceeds maximum height"));
        }
        let encoded = encode_internal_node(digest, level, &entries, self.maximum_node_bytes)?;
        let parent = self.write_node(digest, encoded)?;
        self.push_child(parent)
    }

    fn write_node(&mut self, digest: [u8; 32], node: EncodedRouteNode) -> Result<RouteChild> {
        let decoded = decode_route_node(&node.bytes, digest, self.maximum_node_bytes)?;
        if decoded.level != node.level
            || decoded.first_resource != node.first_resource
            || decoded.last_resource != node.last_resource
            || decoded.entries.len() != node.entry_count as usize
            || checksum::hash(&node.bytes) != node.crc32
        {
            return Err(corrupt("streamed route node failed self-verification"));
        }
        let offset = self.offset;
        self.output
            .write_all(&node.bytes)
            .map_err(|error| StableError::new("ARTIFACT_STREAM_IO", error.to_string()))?;
        self.offset = self
            .offset
            .checked_add(node.bytes.len() as u64)
            .ok_or_else(|| limit("route stream file offset overflows"))?;
        self.summary.node_count = self
            .summary
            .node_count
            .checked_add(1)
            .ok_or_else(|| limit("route node total overflows"))?;
        Ok(RouteChild {
            first_resource: node.first_resource,
            last_resource: node.last_resource,
            child_offset: offset,
            child_bytes: u32::try_from(node.bytes.len())
                .map_err(|_| limit("route child bytes exceed u32"))?,
            child_level: node.level,
            entry_count: node.entry_count,
            child_crc32: node.crc32,
        })
    }

    fn validate_pending_leaf(&self) -> Result<()> {
        let state = self.tenant_ref()?;
        encode_leaf_node(
            state.digest,
            &state.pending_leaf,
            0,
            self.maximum_node_bytes,
        )
        .map(|_| ())
    }

    fn validate_level(&self, index: usize) -> Result<()> {
        let state = self.tenant_ref()?;
        encode_internal_node(
            state.digest,
            u16::try_from(index + 1).map_err(|_| limit("route tree level exceeds u16"))?,
            &state.levels[index],
            self.maximum_node_bytes,
        )
        .map(|_| ())
    }

    fn pending_child_count(&self) -> Result<usize> {
        self.tenant_ref()?
            .levels
            .iter()
            .try_fold(0_usize, |total, entries| {
                total
                    .checked_add(entries.len())
                    .ok_or_else(|| limit("route root candidate count overflows"))
            })
    }

    fn tenant_ref(&self) -> Result<&TenantState> {
        self.tenant
            .as_ref()
            .ok_or_else(|| corrupt("route stream has no current tenant"))
    }

    fn tenant_mut(&mut self) -> Result<&mut TenantState> {
        self.tenant
            .as_mut()
            .ok_or_else(|| corrupt("route stream has no current tenant"))
    }
}
