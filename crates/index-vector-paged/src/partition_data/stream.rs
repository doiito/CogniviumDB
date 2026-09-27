use cognivium_common::Result;
use cognivium_page_codec::PageCodecEncoderPool;

use super::plan::{PartitionDataBuildConfig, PartitionDataRecordSource};
use super::{
    PARTITION_DATA_FILE_HEADER_BYTES, PartitionDataPagePosition, PartitionDataPageSummary,
    PartitionDataRecord, corrupt, decoded_record_bytes, encode_partition_data_page, limit,
};

const LAYOUT_DOMAIN: &[u8] = b"cognivium.partition-data.layout.v1\0";
type PageVisitor<'a> =
    dyn FnMut(&[PartitionDataRecord], &[u8], PartitionDataPageSummary) -> Result<()> + 'a;

pub(super) fn new_layout_hasher() -> blake3::Hasher {
    let mut hasher = blake3::Hasher::new();
    hasher.update(LAYOUT_DOMAIN);
    hasher
}

pub(super) fn update_layout_hasher(hasher: &mut blake3::Hasher, record: &PartitionDataRecord) {
    let tenant = record.key.tenant.as_str().as_bytes();
    let resource = record.key.resource_id.as_str().as_bytes();
    hasher.update(&(tenant.len() as u32).to_le_bytes());
    hasher.update(tenant);
    hasher.update(&record.key.partition_ordinal.to_le_bytes());
    hasher.update(&record.key.locality_key.0);
    hasher.update(&(resource.len() as u32).to_le_bytes());
    hasher.update(resource);
    hasher.update(&record.source_commit.0.to_le_bytes());
}

pub(super) fn finish_layout_digest(hasher: blake3::Hasher, record_count: u64) -> [u8; 32] {
    if record_count == 0 {
        *blake3::hash(&[]).as_bytes()
    } else {
        *hasher.finalize().as_bytes()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PartitionDataStreamSummary {
    pub record_count: u64,
    pub page_count: u64,
    pub tenant_count: u64,
    pub nonempty_partition_count: u64,
    pub decoded_payload_bytes: u64,
    pub page_region_bytes: u64,
    pub maximum_page_bytes: u32,
    pub maximum_records_per_page: u32,
    pub maximum_tenant_bytes: u32,
    pub maximum_resource_id_bytes: u32,
    pub locality_layout_digest: [u8; 32],
    pub pages_digest: [u8; 32],
}

pub(super) fn stream_partition_data_pages(
    source: &mut dyn PartitionDataRecordSource,
    config: PartitionDataBuildConfig,
    encoders: &mut PageCodecEncoderPool,
    visitor: &mut PageVisitor<'_>,
) -> Result<PartitionDataStreamSummary> {
    let config = config.validate_with_runtime(encoders.runtime())?;
    let mut state = StreamState::new(config);
    while let Some(record) = source.next_record()? {
        state.push(record, encoders, visitor)?;
    }
    if source.next_record()?.is_some() {
        return Err(corrupt(
            "partition data source resumed after declaring end-of-stream",
        ));
    }
    state.finish(encoders, visitor)
}

struct StreamState {
    config: PartitionDataBuildConfig,
    buffered: Vec<PartitionDataRecord>,
    buffered_decoded_bytes: usize,
    record_count: u64,
    page_count: u64,
    tenant_count: u64,
    nonempty_partition_count: u64,
    decoded_payload_bytes: u64,
    page_region_bytes: u64,
    maximum_page_bytes: u32,
    maximum_records_per_page: u32,
    maximum_tenant_bytes: u32,
    maximum_resource_id_bytes: u32,
    previous_key: Option<super::PartitionDataKey>,
    layout_hasher: blake3::Hasher,
    pages_hasher: blake3::Hasher,
}

impl StreamState {
    fn new(config: PartitionDataBuildConfig) -> Self {
        let layout_hasher = new_layout_hasher();
        Self {
            config,
            buffered: Vec::new(),
            buffered_decoded_bytes: 0,
            record_count: 0,
            page_count: 0,
            tenant_count: 0,
            nonempty_partition_count: 0,
            decoded_payload_bytes: 0,
            page_region_bytes: 0,
            maximum_page_bytes: 0,
            maximum_records_per_page: 0,
            maximum_tenant_bytes: 0,
            maximum_resource_id_bytes: 0,
            previous_key: None,
            layout_hasher,
            pages_hasher: blake3::Hasher::new(),
        }
    }

    fn push(
        &mut self,
        record: PartitionDataRecord,
        encoders: &mut PageCodecEncoderPool,
        visitor: &mut PageVisitor<'_>,
    ) -> Result<()> {
        record.validate(self.config.page)?;
        if self
            .previous_key
            .as_ref()
            .is_some_and(|previous| previous >= &record.key)
        {
            return Err(corrupt(
                "partition data source is not in strict locality tuple order",
            ));
        }
        let record_bytes = decoded_record_bytes(&record, self.config.page)?;
        if record_bytes > self.config.page.maximum_decoded_payload_bytes as usize {
            return Err(limit(
                "one partition data record exceeds the decoded page limit",
            ));
        }
        let crosses_partition = self.buffered.first().is_some_and(|first| {
            first.key.tenant != record.key.tenant
                || first.key.partition_ordinal != record.key.partition_ordinal
        });
        let exceeds_target = !self.buffered.is_empty()
            && self
                .buffered_decoded_bytes
                .checked_add(record_bytes)
                .is_none_or(|bytes| bytes > self.config.target_decoded_payload_bytes as usize);
        if crosses_partition || exceeds_target {
            self.flush(encoders, visitor)?;
        }
        self.buffered_decoded_bytes = self
            .buffered_decoded_bytes
            .checked_add(record_bytes)
            .ok_or_else(|| limit("partition data buffered payload bytes overflow"))?;
        self.observe_logical_record(&record)?;
        self.previous_key = Some(record.key.clone());
        self.buffered.push(record);
        Ok(())
    }

    fn observe_logical_record(&mut self, record: &PartitionDataRecord) -> Result<()> {
        let is_new_tenant = self
            .previous_key
            .as_ref()
            .is_none_or(|previous| previous.tenant != record.key.tenant);
        let is_new_partition = self.previous_key.as_ref().is_none_or(|previous| {
            previous.tenant != record.key.tenant
                || previous.partition_ordinal != record.key.partition_ordinal
        });
        self.record_count = self
            .record_count
            .checked_add(1)
            .ok_or_else(|| limit("partition data record count overflows"))?;
        if is_new_tenant {
            self.tenant_count = self
                .tenant_count
                .checked_add(1)
                .ok_or_else(|| limit("partition data tenant count overflows"))?;
        }
        if is_new_partition {
            self.nonempty_partition_count = self
                .nonempty_partition_count
                .checked_add(1)
                .ok_or_else(|| limit("partition data nonempty partition count overflows"))?;
        }
        self.maximum_tenant_bytes = self.maximum_tenant_bytes.max(
            u32::try_from(record.key.tenant.as_str().len())
                .map_err(|_| limit("partition data tenant length exceeds u32"))?,
        );
        self.maximum_resource_id_bytes = self.maximum_resource_id_bytes.max(
            u32::try_from(record.key.resource_id.as_str().len())
                .map_err(|_| limit("partition data resource ID length exceeds u32"))?,
        );
        update_layout_hasher(&mut self.layout_hasher, record);
        Ok(())
    }

    fn flush(
        &mut self,
        encoders: &mut PageCodecEncoderPool,
        visitor: &mut PageVisitor<'_>,
    ) -> Result<()> {
        if self.buffered.is_empty() {
            return Ok(());
        }
        let page_offset = (PARTITION_DATA_FILE_HEADER_BYTES as u64)
            .checked_add(self.page_region_bytes)
            .ok_or_else(|| limit("partition data page offset overflows"))?;
        let first_record_ordinal = self
            .record_count
            .checked_sub(self.buffered.len() as u64)
            .ok_or_else(|| corrupt("partition data buffered ordinal underflows"))?;
        let (page, summary) = encode_partition_data_page(
            &self.buffered,
            self.config.page,
            PartitionDataPagePosition {
                page_offset,
                first_record_ordinal,
            },
            self.config.requested_codec,
            encoders,
        )?;
        visitor(&self.buffered, &page, summary)?;
        self.pages_hasher.update(&page);
        self.page_count = self
            .page_count
            .checked_add(1)
            .ok_or_else(|| limit("partition data page count overflows"))?;
        self.decoded_payload_bytes = self
            .decoded_payload_bytes
            .checked_add(u64::from(summary.decoded_payload_bytes))
            .ok_or_else(|| limit("partition data decoded payload total overflows"))?;
        self.page_region_bytes = self
            .page_region_bytes
            .checked_add(u64::from(summary.page_bytes))
            .ok_or_else(|| limit("partition data page region bytes overflow"))?;
        self.maximum_page_bytes = self.maximum_page_bytes.max(summary.page_bytes);
        self.maximum_records_per_page = self.maximum_records_per_page.max(summary.record_count);
        self.buffered.clear();
        self.buffered_decoded_bytes = 0;
        Ok(())
    }

    fn finish(
        mut self,
        encoders: &mut PageCodecEncoderPool,
        visitor: &mut PageVisitor<'_>,
    ) -> Result<PartitionDataStreamSummary> {
        self.flush(encoders, visitor)?;
        let locality_layout_digest = finish_layout_digest(self.layout_hasher, self.record_count);
        Ok(PartitionDataStreamSummary {
            record_count: self.record_count,
            page_count: self.page_count,
            tenant_count: self.tenant_count,
            nonempty_partition_count: self.nonempty_partition_count,
            decoded_payload_bytes: self.decoded_payload_bytes,
            page_region_bytes: self.page_region_bytes,
            maximum_page_bytes: self.maximum_page_bytes,
            maximum_records_per_page: self.maximum_records_per_page,
            maximum_tenant_bytes: self.maximum_tenant_bytes,
            maximum_resource_id_bytes: self.maximum_resource_id_bytes,
            locality_layout_digest,
            pages_digest: *self.pages_hasher.finalize().as_bytes(),
        })
    }
}
