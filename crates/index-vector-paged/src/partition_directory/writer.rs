use std::io::{Read, Seek, SeekFrom, Write};

use cognivium_common::{Result, StableError, checksum};

use super::file::{MAX_PARTITION_DIRECTORY_HEIGHT, PARTITION_DIRECTORY_FILE_HEADER_BYTES};
use super::{
    EncodedPartitionDirectoryNode, PartitionDirectoryBuildPlan, PartitionDirectoryBuildShape,
    PartitionDirectoryChild, PartitionDirectoryFileIdentity, PartitionDirectoryFileSummary,
    PartitionDirectoryRecord, corrupt, decode_partition_directory_node,
    encode_partition_directory_file_header, encode_partition_directory_internal,
    encode_partition_directory_leaf, limit, plan_partition_directory_build,
};

#[derive(Debug)]
pub struct PartitionDirectoryStreamOutput<W> {
    pub output: W,
    pub summary: PartitionDirectoryFileSummary,
}

#[derive(Debug)]
struct WrittenLeaf {
    offset: u64,
    records: Vec<PartitionDirectoryRecord>,
    byte_length: usize,
}

#[derive(Debug)]
pub struct PartitionDirectoryStreamWriter<W> {
    output: W,
    maximum_node_bytes: usize,
    identity: PartitionDirectoryFileIdentity,
    plan: PartitionDirectoryBuildPlan,
    offset: u64,
    pending_leaf: Vec<PartitionDirectoryRecord>,
    written_leaf: Option<WrittenLeaf>,
    levels: Vec<Vec<PartitionDirectoryChild>>,
    previous_key: Option<super::PartitionDirectoryKey>,
    entry_count: u64,
    tenant_count: u64,
    total_record_count: u64,
    next_fp32_offset: u64,
    next_quant_offset: u64,
    node_count: u64,
    leaf_count: u64,
}

impl<W: Read + Write + Seek> PartitionDirectoryStreamWriter<W> {
    pub fn new(
        mut output: W,
        maximum_node_bytes: usize,
        identity: PartitionDirectoryFileIdentity,
        plan: PartitionDirectoryBuildPlan,
    ) -> Result<Self> {
        super::build_empty_partition_directory_file(maximum_node_bytes, identity)?;
        if plan != plan_partition_directory_build(plan.shape, maximum_node_bytes)? {
            return Err(corrupt("partition-directory build plan is not canonical"));
        }
        if output.seek(SeekFrom::End(0)).map_err(stream_io)? != 0 {
            return Err(corrupt("partition-directory staging output is not empty"));
        }
        output
            .write_all(&vec![0; PARTITION_DIRECTORY_FILE_HEADER_BYTES])
            .map_err(stream_io)?;
        Ok(Self {
            output,
            maximum_node_bytes,
            identity,
            plan,
            offset: PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64,
            pending_leaf: Vec::new(),
            written_leaf: None,
            levels: Vec::new(),
            previous_key: None,
            entry_count: 0,
            tenant_count: 0,
            total_record_count: 0,
            next_fp32_offset: u64::from(identity.fp32_data_header_bytes),
            next_quant_offset: u64::from(identity.quant_data_header_bytes),
            node_count: 0,
            leaf_count: 0,
        })
    }

    pub fn push(&mut self, record: PartitionDirectoryRecord) -> Result<()> {
        let next_count = self
            .entry_count
            .checked_add(1)
            .ok_or_else(|| limit("partition-directory entry count overflows"))?;
        if next_count > self.plan.shape.entry_count
            || record.key.tenant.as_str().len() > self.plan.shape.maximum_tenant_bytes as usize
        {
            return Err(limit(
                "partition-directory record exceeds its frozen build shape",
            ));
        }
        record.range.validate(&record.key, self.identity)?;
        if self
            .previous_key
            .as_ref()
            .is_some_and(|previous| previous >= &record.key)
        {
            return Err(corrupt(
                "partition-directory stream keys are not strictly ordered",
            ));
        }
        if record.range.fp32_offset != self.next_fp32_offset
            || record.range.quant_offset != self.next_quant_offset
        {
            return Err(corrupt(
                "partition-directory data ranges have a gap, overlap, or wrong order",
            ));
        }
        let next_fp32_offset = record
            .range
            .fp32_offset
            .checked_add(record.range.fp32_bytes)
            .ok_or_else(|| limit("partition-directory FP32 offset overflows"))?;
        let next_quant_offset = record
            .range
            .quant_offset
            .checked_add(record.range.quant_bytes)
            .ok_or_else(|| limit("partition-directory quantized offset overflows"))?;
        let next_record_count = self
            .total_record_count
            .checked_add(record.range.record_count)
            .ok_or_else(|| limit("partition-directory record count overflows"))?;
        let tenant_changed = self
            .previous_key
            .as_ref()
            .is_none_or(|previous| previous.tenant != record.key.tenant);
        let next_tenant_count = self
            .tenant_count
            .checked_add(u64::from(tenant_changed))
            .ok_or_else(|| limit("partition-directory tenant count overflows"))?;

        self.pending_leaf.push(record.clone());
        match encode_partition_directory_leaf(&self.pending_leaf, 0, self.maximum_node_bytes) {
            Ok(_) => {}
            Err(error)
                if error.code == "PAGED_VECTOR_PARTITION_DIRECTORY_LIMIT"
                    && self.pending_leaf.len() > 1 =>
            {
                let overflow = self
                    .pending_leaf
                    .pop()
                    .ok_or_else(|| corrupt("partition-directory leaf overflow is missing"))?;
                self.write_pending_leaf()?;
                self.pending_leaf.push(overflow);
                encode_partition_directory_leaf(&self.pending_leaf, 0, self.maximum_node_bytes)?;
            }
            Err(error) => return Err(error),
        }
        self.previous_key = Some(record.key);
        self.entry_count = next_count;
        self.tenant_count = next_tenant_count;
        self.total_record_count = next_record_count;
        self.next_fp32_offset = next_fp32_offset;
        self.next_quant_offset = next_quant_offset;
        Ok(())
    }

    pub fn finish(mut self) -> Result<PartitionDirectoryStreamOutput<W>> {
        if self.entry_count != self.plan.shape.entry_count
            || self.tenant_count != self.plan.shape.tenant_count
            || self.total_record_count != self.plan.shape.total_record_count
        {
            return Err(corrupt(
                "partition-directory input counts disagree with the frozen build shape",
            ));
        }
        if self.next_fp32_offset != self.identity.fp32_data_file_bytes
            || self.next_quant_offset != self.identity.quant_data_file_bytes
        {
            return Err(corrupt(
                "partition-directory ranges do not cover both data files",
            ));
        }
        if self.entry_count == 0 {
            let header = super::build_empty_partition_directory_file(
                self.maximum_node_bytes,
                self.identity,
            )?;
            self.rewrite(0, &header)?;
            self.output.flush().map_err(stream_io)?;
            self.output.seek(SeekFrom::End(0)).map_err(stream_io)?;
            return Ok(PartitionDirectoryStreamOutput {
                output: self.output,
                summary: super::inspect_partition_directory_file_header(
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
                .ok_or_else(|| corrupt("partition-directory writer lost root candidates"))?;
            self.collapse_level(index)?;
        }
        let root = self
            .levels
            .iter_mut()
            .find_map(Vec::pop)
            .ok_or_else(|| corrupt("partition-directory writer has no root"))?;
        if self.levels.iter().any(|entries| !entries.is_empty()) {
            return Err(corrupt(
                "partition-directory writer retained multiple roots",
            ));
        }
        let maximum_height = root
            .child_level
            .checked_add(1)
            .filter(|height| *height <= MAX_PARTITION_DIRECTORY_HEIGHT)
            .ok_or_else(|| limit("partition-directory tree exceeds maximum height"))?;
        if root.entry_count != self.entry_count || root.record_count != self.total_record_count {
            return Err(corrupt("partition-directory root counts are inconsistent"));
        }
        self.output.flush().map_err(stream_io)?;
        let nodes_digest = self.read_nodes_digest()?;
        let summary = PartitionDirectoryFileSummary {
            entry_count: self.entry_count,
            node_count: self.node_count,
            leaf_count: self.leaf_count,
            tenant_count: self.tenant_count,
            total_record_count: self.total_record_count,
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
            return Err(corrupt(
                "partition-directory writer exceeded its frozen build plan",
            ));
        }
        let header = encode_partition_directory_file_header(
            self.maximum_node_bytes,
            self.identity,
            summary,
        )?;
        self.rewrite(0, &header)?;
        self.output.flush().map_err(stream_io)?;
        self.output.seek(SeekFrom::End(0)).map_err(stream_io)?;
        Ok(PartitionDirectoryStreamOutput {
            output: self.output,
            summary,
        })
    }

    fn write_pending_leaf(&mut self) -> Result<()> {
        let records = std::mem::take(&mut self.pending_leaf);
        if records.is_empty() {
            return Ok(());
        }
        let encoded = encode_partition_directory_leaf(&records, 0, self.maximum_node_bytes)?;
        let leaf = WrittenLeaf {
            offset: self.offset,
            byte_length: encoded.bytes.len(),
            records,
        };
        self.write_bytes(&encoded.bytes)?;
        self.node_count = self
            .node_count
            .checked_add(1)
            .ok_or_else(|| limit("partition-directory node count overflows"))?;
        self.leaf_count = self
            .leaf_count
            .checked_add(1)
            .ok_or_else(|| limit("partition-directory leaf count overflows"))?;
        if let Some(previous) = self.written_leaf.replace(leaf) {
            let next_offset = self
                .written_leaf
                .as_ref()
                .ok_or_else(|| corrupt("partition-directory next leaf is missing"))?
                .offset;
            let patched = encode_partition_directory_leaf(
                &previous.records,
                next_offset,
                self.maximum_node_bytes,
            )?;
            if patched.bytes.len() != previous.byte_length {
                return Err(corrupt(
                    "partition-directory leaf patch changed its byte length",
                ));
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
            .ok_or_else(|| corrupt("partition-directory final leaf is missing"))?;
        let encoded = encode_partition_directory_leaf(&leaf.records, 0, self.maximum_node_bytes)?;
        if encoded.bytes.len() != leaf.byte_length {
            return Err(corrupt(
                "partition-directory final leaf changed its byte length",
            ));
        }
        self.push_child(child_from(leaf.offset, encoded)?)
    }

    fn push_child(&mut self, child: PartitionDirectoryChild) -> Result<()> {
        let index = child.child_level as usize;
        if index >= MAX_PARTITION_DIRECTORY_HEIGHT as usize {
            return Err(limit("partition-directory tree exceeds maximum height"));
        }
        if self.levels.len() <= index {
            self.levels.resize_with(index + 1, Vec::new);
        }
        self.levels[index].push(child);
        let level = u16::try_from(index + 1)
            .map_err(|_| limit("partition-directory tree level exceeds u16"))?;
        match encode_partition_directory_internal(
            level,
            &self.levels[index],
            self.maximum_node_bytes,
        ) {
            Ok(_) => Ok(()),
            Err(error)
                if error.code == "PAGED_VECTOR_PARTITION_DIRECTORY_LIMIT"
                    && self.levels[index].len() > 1 =>
            {
                let overflow = self.levels[index]
                    .pop()
                    .ok_or_else(|| corrupt("partition-directory child overflow is missing"))?;
                let entries = std::mem::take(&mut self.levels[index]);
                let encoded =
                    encode_partition_directory_internal(level, &entries, self.maximum_node_bytes)?;
                let parent = self.write_node(encoded)?;
                self.push_child(parent)?;
                self.levels[index].push(overflow);
                encode_partition_directory_internal(
                    level,
                    &self.levels[index],
                    self.maximum_node_bytes,
                )?;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn collapse_level(&mut self, index: usize) -> Result<()> {
        let entries = std::mem::take(&mut self.levels[index]);
        if entries.is_empty() {
            return Err(corrupt(
                "cannot collapse an empty partition-directory level",
            ));
        }
        let level = u16::try_from(index + 1)
            .map_err(|_| limit("partition-directory tree level exceeds u16"))?;
        if level >= MAX_PARTITION_DIRECTORY_HEIGHT {
            return Err(limit("partition-directory tree exceeds maximum height"));
        }
        let encoded =
            encode_partition_directory_internal(level, &entries, self.maximum_node_bytes)?;
        let parent = self.write_node(encoded)?;
        self.push_child(parent)
    }

    fn write_node(
        &mut self,
        node: EncodedPartitionDirectoryNode,
    ) -> Result<PartitionDirectoryChild> {
        let decoded = decode_partition_directory_node(&node.bytes, self.maximum_node_bytes)?;
        if decoded.level != node.level
            || decoded.first_key != node.first_key
            || decoded.last_key != node.last_key
            || decoded.entries.len() != node.direct_entry_count as usize
            || checksum::hash(&node.bytes) != node.crc32
        {
            return Err(corrupt(
                "streamed partition-directory node failed self-verification",
            ));
        }
        let offset = self.offset;
        self.write_bytes(&node.bytes)?;
        self.node_count = self
            .node_count
            .checked_add(1)
            .ok_or_else(|| limit("partition-directory node count overflows"))?;
        child_from(offset, node)
    }

    fn write_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let next_offset = self
            .offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| limit("partition-directory file offset overflows"))?;
        if next_offset > self.plan.final_bytes_upper_bound {
            return Err(corrupt(
                "partition-directory writer exceeded planned final bytes",
            ));
        }
        self.output.write_all(bytes).map_err(stream_io)?;
        self.offset = next_offset;
        Ok(())
    }

    fn rewrite(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        let end = offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| limit("partition-directory rewrite range overflows"))?;
        if end > self.offset {
            return Err(corrupt("partition-directory rewrite exceeds emitted bytes"));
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
            .seek(SeekFrom::Start(
                PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64,
            ))
            .map_err(stream_io)?;
        let mut remaining = self
            .offset
            .checked_sub(PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64)
            .ok_or_else(|| corrupt("partition-directory file is shorter than its header"))?;
        let mut buffer = vec![0_u8; 64 * 1024];
        let mut hasher = blake3::Hasher::new();
        while remaining != 0 {
            let count = usize::try_from(remaining.min(buffer.len() as u64))
                .map_err(|_| limit("partition-directory readback exceeds address space"))?;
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
                .ok_or_else(|| limit("partition-directory root candidate count overflows"))
        })
    }
}

pub fn build_partition_directory_file(
    records: impl IntoIterator<Item = PartitionDirectoryRecord>,
    maximum_node_bytes: usize,
    identity: PartitionDirectoryFileIdentity,
) -> Result<(Vec<u8>, PartitionDirectoryFileSummary)> {
    let records = records.into_iter().collect::<Vec<_>>();
    let shape = PartitionDirectoryBuildShape::from_records(&records)?;
    let plan = plan_partition_directory_build(shape, maximum_node_bytes)?;
    let mut writer = PartitionDirectoryStreamWriter::new(
        std::io::Cursor::new(Vec::new()),
        maximum_node_bytes,
        identity,
        plan,
    )?;
    for record in records {
        writer.push(record)?;
    }
    let output = writer.finish()?;
    Ok((output.output.into_inner(), output.summary))
}

fn child_from(offset: u64, node: EncodedPartitionDirectoryNode) -> Result<PartitionDirectoryChild> {
    Ok(PartitionDirectoryChild {
        first_key: node.first_key,
        last_key: node.last_key,
        child_offset: offset,
        child_bytes: u32::try_from(node.bytes.len())
            .map_err(|_| limit("partition-directory child bytes exceed u32"))?,
        child_level: node.level,
        entry_count: node.subtree_entry_count,
        record_count: node.subtree_record_count,
        child_crc32: node.crc32,
    })
}

fn stream_io(error: std::io::Error) -> StableError {
    StableError::new("ARTIFACT_STREAM_IO", error.to_string())
}
