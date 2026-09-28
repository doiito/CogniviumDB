use std::io::{Read, Seek, SeekFrom, Write};

use cognivium_common::{Result, StableError, checksum};

use super::file::{MAX_POINT_ROUTE_HEIGHT, POINT_ROUTE_FILE_HEADER_BYTES};
use super::{
    EncodedPointRouteNode, PointRouteBuildPlan, PointRouteBuildShape, PointRouteChild,
    PointRouteFileIdentity, PointRouteFileSummary, PointRouteRecord, corrupt,
    decode_point_route_node, encode_point_route_file_header, encode_point_route_internal,
    encode_point_route_leaf, limit, plan_point_route_build,
};

#[derive(Debug)]
pub struct PointRouteStreamOutput<W> {
    pub output: W,
    pub summary: PointRouteFileSummary,
}

#[derive(Debug)]
struct WrittenLeaf {
    offset: u64,
    records: Vec<PointRouteRecord>,
    byte_length: usize,
}

#[derive(Debug)]
pub struct PointRouteStreamWriter<W> {
    output: W,
    maximum_node_bytes: usize,
    identity: PointRouteFileIdentity,
    plan: PointRouteBuildPlan,
    offset: u64,
    pending_leaf: Vec<PointRouteRecord>,
    written_leaf: Option<WrittenLeaf>,
    levels: Vec<Vec<PointRouteChild>>,
    previous_key: Option<super::PointRouteKey>,
    entry_count: u64,
    node_count: u64,
    leaf_count: u64,
}

impl<W: Read + Write + Seek> PointRouteStreamWriter<W> {
    pub fn new(
        mut output: W,
        maximum_node_bytes: usize,
        identity: PointRouteFileIdentity,
        plan: PointRouteBuildPlan,
    ) -> Result<Self> {
        // Reuse the canonical empty encoder as configuration validation.
        super::build_empty_point_route_file(maximum_node_bytes, identity)?;
        if plan != plan_point_route_build(plan.shape, maximum_node_bytes)? {
            return Err(corrupt("point-route build plan is not canonical"));
        }
        if output.seek(SeekFrom::End(0)).map_err(stream_io)? != 0 {
            return Err(corrupt("point-route staging output is not empty"));
        }
        output
            .write_all(&vec![0; POINT_ROUTE_FILE_HEADER_BYTES])
            .map_err(stream_io)?;
        Ok(Self {
            output,
            maximum_node_bytes,
            identity,
            plan,
            offset: POINT_ROUTE_FILE_HEADER_BYTES as u64,
            pending_leaf: Vec::new(),
            written_leaf: None,
            levels: Vec::new(),
            previous_key: None,
            entry_count: 0,
            node_count: 0,
            leaf_count: 0,
        })
    }

    pub fn push(&mut self, record: PointRouteRecord) -> Result<()> {
        record.key.validate()?;
        let next_count = self
            .entry_count
            .checked_add(1)
            .ok_or_else(|| limit("point-route entry count overflows"))?;
        if next_count > self.plan.shape.record_count
            || record.key.tenant.as_str().len() > self.plan.shape.maximum_tenant_bytes as usize
            || record.key.resource_id.as_str().len()
                > self.plan.shape.maximum_resource_id_bytes as usize
        {
            return Err(limit("point-route record exceeds its frozen build shape"));
        }
        record.locator.validate(
            crate::partition_data::PARTITION_DATA_FILE_HEADER_BYTES as u64,
            self.identity.fp32_data_file_bytes,
        )?;
        if self
            .previous_key
            .as_ref()
            .is_some_and(|previous| previous >= &record.key)
        {
            return Err(corrupt("point-route stream keys are not strictly ordered"));
        }
        self.pending_leaf.push(record.clone());
        match encode_point_route_leaf(&self.pending_leaf, 0, self.maximum_node_bytes) {
            Ok(_) => {}
            Err(error)
                if error.code == "PAGED_VECTOR_POINT_ROUTE_LIMIT"
                    && self.pending_leaf.len() > 1 =>
            {
                let overflow = self
                    .pending_leaf
                    .pop()
                    .ok_or_else(|| corrupt("point-route leaf overflow is missing"))?;
                self.write_pending_leaf()?;
                self.pending_leaf.push(overflow);
                encode_point_route_leaf(&self.pending_leaf, 0, self.maximum_node_bytes)?;
            }
            Err(error) => return Err(error),
        }
        self.previous_key = Some(record.key);
        self.entry_count = next_count;
        Ok(())
    }

    pub fn finish(mut self) -> Result<PointRouteStreamOutput<W>> {
        if self.entry_count != self.plan.shape.record_count {
            return Err(corrupt(
                "point-route input count disagrees with its frozen build shape",
            ));
        }
        if self.entry_count == 0 {
            let header =
                super::build_empty_point_route_file(self.maximum_node_bytes, self.identity)?;
            self.rewrite(0, &header)?;
            self.output.flush().map_err(stream_io)?;
            self.output.seek(SeekFrom::End(0)).map_err(stream_io)?;
            return Ok(PointRouteStreamOutput {
                output: self.output,
                summary: super::inspect_point_route_file_header(
                    &header,
                    self.maximum_node_bytes,
                    self.identity,
                )?,
            });
        }
        self.write_pending_leaf()?;
        self.finalize_last_leaf()?;
        while self.pending_child_count()? > 1 {
            let index = self
                .levels
                .iter()
                .position(|entries| !entries.is_empty())
                .ok_or_else(|| corrupt("point-route writer lost root candidates"))?;
            self.collapse_level(index)?;
        }
        let root = self
            .levels
            .iter_mut()
            .find_map(Vec::pop)
            .ok_or_else(|| corrupt("point-route writer has no root"))?;
        if self.levels.iter().any(|entries| !entries.is_empty()) {
            return Err(corrupt("point-route writer retained multiple roots"));
        }
        let maximum_height = root
            .child_level
            .checked_add(1)
            .filter(|height| *height <= MAX_POINT_ROUTE_HEIGHT)
            .ok_or_else(|| limit("point-route tree exceeds maximum height"))?;
        if root.entry_count as u64 != self.entry_count {
            return Err(corrupt("point-route root entry count is inconsistent"));
        }
        self.output.flush().map_err(stream_io)?;
        let nodes_digest = self.read_nodes_digest()?;
        let summary = PointRouteFileSummary {
            entry_count: self.entry_count,
            node_count: self.node_count,
            leaf_count: self.leaf_count,
            maximum_height,
            file_bytes: self.offset,
            root_offset: root.child_offset,
            root_bytes: root.child_bytes,
            root_crc32: root.child_crc32,
            nodes_digest,
        };
        if summary.node_count > self.plan.node_count_upper_bound
            || summary.leaf_count > self.plan.leaf_count_upper_bound
            || summary.maximum_height > self.plan.maximum_height
            || summary.file_bytes > self.plan.final_bytes_upper_bound
        {
            return Err(corrupt("point-route writer exceeded its frozen build plan"));
        }
        let header =
            encode_point_route_file_header(self.maximum_node_bytes, self.identity, summary)?;
        self.rewrite(0, &header)?;
        self.output.flush().map_err(stream_io)?;
        self.output.seek(SeekFrom::End(0)).map_err(stream_io)?;
        Ok(PointRouteStreamOutput {
            output: self.output,
            summary,
        })
    }

    fn write_pending_leaf(&mut self) -> Result<()> {
        let records = std::mem::take(&mut self.pending_leaf);
        if records.is_empty() {
            return Ok(());
        }
        let encoded = encode_point_route_leaf(&records, 0, self.maximum_node_bytes)?;
        let leaf = WrittenLeaf {
            offset: self.offset,
            byte_length: encoded.bytes.len(),
            records,
        };
        self.write_bytes(&encoded.bytes)?;
        self.node_count = self
            .node_count
            .checked_add(1)
            .ok_or_else(|| limit("point-route node count overflows"))?;
        self.leaf_count = self
            .leaf_count
            .checked_add(1)
            .ok_or_else(|| limit("point-route leaf count overflows"))?;
        if let Some(previous) = self.written_leaf.replace(leaf) {
            let next_offset = self
                .written_leaf
                .as_ref()
                .ok_or_else(|| corrupt("point-route next leaf is missing"))?
                .offset;
            let patched =
                encode_point_route_leaf(&previous.records, next_offset, self.maximum_node_bytes)?;
            if patched.bytes.len() != previous.byte_length {
                return Err(corrupt("point-route leaf patch changed its byte length"));
            }
            self.rewrite(previous.offset, &patched.bytes)?;
            self.push_child(child_from(previous.offset, patched)?)?;
        }
        Ok(())
    }

    fn finalize_last_leaf(&mut self) -> Result<()> {
        let leaf = self
            .written_leaf
            .take()
            .ok_or_else(|| corrupt("point-route final leaf is missing"))?;
        let encoded = encode_point_route_leaf(&leaf.records, 0, self.maximum_node_bytes)?;
        if encoded.bytes.len() != leaf.byte_length {
            return Err(corrupt("point-route final leaf changed its byte length"));
        }
        self.push_child(child_from(leaf.offset, encoded)?)
    }

    fn push_child(&mut self, child: PointRouteChild) -> Result<()> {
        let index = child.child_level as usize;
        if index >= MAX_POINT_ROUTE_HEIGHT as usize {
            return Err(limit("point-route tree exceeds maximum height"));
        }
        if self.levels.len() <= index {
            self.levels.resize_with(index + 1, Vec::new);
        }
        self.levels[index].push(child);
        let level =
            u16::try_from(index + 1).map_err(|_| limit("point-route tree level exceeds u16"))?;
        match encode_point_route_internal(level, &self.levels[index], self.maximum_node_bytes) {
            Ok(_) => Ok(()),
            Err(error)
                if error.code == "PAGED_VECTOR_POINT_ROUTE_LIMIT"
                    && self.levels[index].len() > 1 =>
            {
                let overflow = self.levels[index]
                    .pop()
                    .ok_or_else(|| corrupt("point-route child overflow is missing"))?;
                let entries = std::mem::take(&mut self.levels[index]);
                let encoded =
                    encode_point_route_internal(level, &entries, self.maximum_node_bytes)?;
                let parent = self.write_node(encoded)?;
                self.push_child(parent)?;
                self.levels[index].push(overflow);
                encode_point_route_internal(level, &self.levels[index], self.maximum_node_bytes)?;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn collapse_level(&mut self, index: usize) -> Result<()> {
        let entries = std::mem::take(&mut self.levels[index]);
        if entries.is_empty() {
            return Err(corrupt("cannot collapse an empty point-route level"));
        }
        let level =
            u16::try_from(index + 1).map_err(|_| limit("point-route tree level exceeds u16"))?;
        if level >= MAX_POINT_ROUTE_HEIGHT {
            return Err(limit("point-route tree exceeds maximum height"));
        }
        let encoded = encode_point_route_internal(level, &entries, self.maximum_node_bytes)?;
        let parent = self.write_node(encoded)?;
        self.push_child(parent)
    }

    fn write_node(&mut self, node: EncodedPointRouteNode) -> Result<PointRouteChild> {
        let decoded = decode_point_route_node(&node.bytes, self.maximum_node_bytes)?;
        if decoded.level != node.level
            || decoded.first_key != node.first_key
            || decoded.last_key != node.last_key
            || decoded.entries.len() != node.entry_count as usize
            || checksum::hash(&node.bytes) != node.crc32
        {
            return Err(corrupt(
                "streamed point-route node failed self-verification",
            ));
        }
        let offset = self.offset;
        self.write_bytes(&node.bytes)?;
        self.node_count = self
            .node_count
            .checked_add(1)
            .ok_or_else(|| limit("point-route node count overflows"))?;
        child_from(offset, node)
    }

    fn write_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let next_offset = self
            .offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| limit("point-route file offset overflows"))?;
        if next_offset > self.plan.final_bytes_upper_bound {
            return Err(corrupt("point-route writer exceeded planned final bytes"));
        }
        self.output.write_all(bytes).map_err(stream_io)?;
        self.offset = next_offset;
        Ok(())
    }

    fn rewrite(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        let end = offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| limit("point-route rewrite range overflows"))?;
        if end > self.offset {
            return Err(corrupt("point-route rewrite exceeds emitted bytes"));
        }
        self.output
            .seek(SeekFrom::Start(offset))
            .map_err(stream_io)?;
        self.output.write_all(bytes).map_err(stream_io)?;
        self.output
            .seek(SeekFrom::Start(self.offset))
            .map_err(stream_io)?;
        Ok(())
    }

    fn read_nodes_digest(&mut self) -> Result<[u8; 32]> {
        self.output
            .seek(SeekFrom::Start(POINT_ROUTE_FILE_HEADER_BYTES as u64))
            .map_err(stream_io)?;
        let mut remaining = self
            .offset
            .checked_sub(POINT_ROUTE_FILE_HEADER_BYTES as u64)
            .ok_or_else(|| corrupt("point-route file is shorter than its header"))?;
        let mut buffer = vec![0_u8; 64 * 1024];
        let mut hasher = blake3::Hasher::new();
        while remaining != 0 {
            let count = usize::try_from(remaining.min(buffer.len() as u64))
                .map_err(|_| limit("point-route readback length exceeds address space"))?;
            self.output
                .read_exact(&mut buffer[..count])
                .map_err(stream_io)?;
            hasher.update(&buffer[..count]);
            remaining -= count as u64;
        }
        self.output
            .seek(SeekFrom::Start(self.offset))
            .map_err(stream_io)?;
        Ok(*hasher.finalize().as_bytes())
    }

    fn pending_child_count(&self) -> Result<usize> {
        self.levels.iter().try_fold(0_usize, |total, entries| {
            total
                .checked_add(entries.len())
                .ok_or_else(|| limit("point-route root candidate count overflows"))
        })
    }
}

pub fn build_point_route_file(
    records: impl IntoIterator<Item = PointRouteRecord>,
    maximum_node_bytes: usize,
    identity: PointRouteFileIdentity,
) -> Result<(Vec<u8>, PointRouteFileSummary)> {
    let records = records.into_iter().collect::<Vec<_>>();
    let shape = PointRouteBuildShape::from_records(&records)?;
    let plan = plan_point_route_build(shape, maximum_node_bytes)?;
    let cursor = std::io::Cursor::new(Vec::new());
    let mut writer = PointRouteStreamWriter::new(cursor, maximum_node_bytes, identity, plan)?;
    for record in records {
        writer.push(record)?;
    }
    let output = writer.finish()?;
    Ok((output.output.into_inner(), output.summary))
}

fn child_from(offset: u64, node: EncodedPointRouteNode) -> Result<PointRouteChild> {
    Ok(PointRouteChild {
        first_key: node.first_key,
        last_key: node.last_key,
        child_offset: offset,
        child_bytes: u32::try_from(node.bytes.len())
            .map_err(|_| limit("point-route child bytes exceed u32"))?,
        child_level: node.level,
        entry_count: node.subtree_entry_count,
        child_crc32: node.crc32,
    })
}

fn stream_io(error: std::io::Error) -> StableError {
    StableError::new("ARTIFACT_STREAM_IO", error.to_string())
}
