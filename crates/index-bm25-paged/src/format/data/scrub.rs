use cognivium_common::{ResourceBudget, Result, checksum};
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::binding::{EntryBinding, PostingBinding};
use crate::metrics::PagedFullTextMetrics;

use super::super::bytes::SliceReader;
use super::super::directory::{DirectoryEntry, EntryKey, EntryKind};
use super::super::{ReadBudget, corrupt};
use super::{
    COMPRESSED_FLAGS, DataIndex, HEADER_BYTES, PAGE_PREFIX_BYTES, PageHeader,
    SequentialRangeReader, decode_document, decode_page, decode_posting, inspect_header_bytes,
    parse_page_header,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DataScrubReport {
    pub(crate) binding: EntryBinding,
    pub(crate) checked_pages: u64,
    pub(crate) checked_bytes: u64,
    pub(crate) document_count: u64,
    pub(crate) term_count: u64,
    pub(crate) tenant_count: u64,
}

#[derive(Debug)]
struct TermGroup {
    key: EntryKey,
    data_start: u64,
    data_end: u64,
    pages: u32,
    records: u64,
    positions: u64,
    last_document: Option<String>,
}

#[derive(Debug)]
struct TenantGroup {
    tenant: String,
    documents: u64,
    total_document_length: u64,
}

impl DataIndex {
    pub(crate) fn scrub(
        &self,
        caller: &mut ResourceBudget,
        codecs: &PageCodecRuntime,
        metrics: &PagedFullTextMetrics,
        base_watermark: CommitSeq,
    ) -> Result<DataScrubReport> {
        if self.shape.file_bytes == HEADER_BYTES as u64 {
            if self.shape.page_count != 0
                || self.shape.document_count != 0
                || self.shape.term_count != 0
            {
                return Err(corrupt("empty data file has non-empty counts"));
            }
            return Ok(DataScrubReport {
                binding: EntryBinding::new(),
                checked_pages: 0,
                checked_bytes: 0,
                document_count: 0,
                term_count: 0,
                tenant_count: 0,
            });
        }

        let mut budget = ReadBudget::new(caller, u64::MAX);
        let extent_bytes = self
            .shape
            .page_bytes
            .saturating_mul(4)
            .clamp(256 * 1024, 1024 * 1024);
        let mut source = SequentialRangeReader::new(
            self.source.as_ref(),
            HEADER_BYTES as u64,
            self.shape.file_bytes,
            extent_bytes,
        )?;
        let mut decoders = PageCodecDecoderPool::with_runtime(codecs.clone());
        let mut entry_binding = EntryBinding::new();
        let mut posting_relations = PostingBinding::new();
        let mut document_relations = PostingBinding::new();
        let mut term_group = None::<TermGroup>;
        let mut tenant_group = None::<TenantGroup>;
        let mut previous_term = None::<EntryKey>;
        let mut previous_document = None::<EntryKey>;
        let mut documents_started = false;
        let mut offset = HEADER_BYTES as u64;
        let mut checked_pages = 0_u64;
        let mut term_count = 0_u64;
        let mut document_count = 0_u64;
        let mut tenant_count = 0_u64;

        while offset < self.shape.file_bytes {
            budget.check_deadline()?;
            let prefix: &[u8; PAGE_PREFIX_BYTES] = source
                .read(offset, PAGE_PREFIX_BYTES, &mut budget, metrics)?
                .try_into()
                .map_err(|_| corrupt("data scrub page prefix is truncated"))?;
            let header_bytes =
                inspect_header_bytes(prefix, offset, self.shape, self.shape.file_bytes)?;
            let encoded_bytes = u32::from_le_bytes(
                prefix[32..36]
                    .try_into()
                    .map_err(|_| corrupt("data scrub encoded length is invalid"))?,
            ) as usize;
            let span_bytes = header_bytes
                .checked_add(encoded_bytes)
                .ok_or_else(|| corrupt("data scrub page span overflows"))?;
            let span = source.read(offset, span_bytes, &mut budget, metrics)?;
            let (header_raw, encoded) = span.split_at(header_bytes);
            let header =
                parse_page_header(header_raw, offset, self.shape.file_bytes, self.shape, None)?;
            if checksum::hash(encoded) != header.encoded_crc32 {
                metrics.checksum_failure();
                return Err(corrupt("data scrub encoded checksum is invalid"));
            }
            let decoded = decode_page(encoded, &header, self.shape, &mut decoders, metrics)?;
            if TenantId::parse(header.key.tenant.clone()).is_err() {
                return Err(corrupt("data page tenant ID is invalid"));
            }
            match header.key.kind {
                EntryKind::Tenant => {
                    return Err(corrupt("tenant entries must not have data pages"));
                }
                EntryKind::Term => {
                    if documents_started {
                        return Err(corrupt("term page follows the document region"));
                    }
                    if term_group
                        .as_ref()
                        .is_some_and(|group| group.key != header.key)
                    {
                        let completed = term_group
                            .take()
                            .ok_or_else(|| corrupt("data term group is missing"))?;
                        finish_term(completed, &mut entry_binding)?;
                        term_count = checked_add(term_count, 1, "term count")?;
                    }
                    if term_group.is_none() {
                        if previous_term.as_ref().is_some_and(|key| key >= &header.key) {
                            return Err(corrupt("data term extents are not strictly ordered"));
                        }
                        previous_term = Some(header.key.clone());
                        term_group = Some(TermGroup {
                            key: header.key.clone(),
                            data_start: offset,
                            data_end: offset,
                            pages: 0,
                            records: 0,
                            positions: 0,
                            last_document: None,
                        });
                    }
                    scan_term_page(
                        term_group
                            .as_mut()
                            .ok_or_else(|| corrupt("data term group is missing"))?,
                        &header,
                        &decoded,
                        base_watermark,
                        &mut posting_relations,
                    )?;
                }
                EntryKind::Document => {
                    if let Some(group) = term_group.take() {
                        finish_term(group, &mut entry_binding)?;
                        term_count = checked_add(term_count, 1, "term count")?;
                    }
                    documents_started = true;
                    if previous_document
                        .as_ref()
                        .is_some_and(|key| key >= &header.key)
                    {
                        return Err(corrupt("data document pages are not strictly ordered"));
                    }
                    previous_document = Some(header.key.clone());
                    let document = decode_document(&decoded, &header.key.value)?;
                    if document.source_commit > base_watermark
                        || ResourceId::parse(header.key.value.clone()).is_err()
                    {
                        return Err(corrupt("data document identity or watermark is invalid"));
                    }
                    for term in document.terms.keys() {
                        document_relations.push(
                            &header.key.tenant,
                            term,
                            &header.key.value,
                            document.source_commit.0,
                            document.length,
                        )?;
                    }
                    entry_binding.push(&DirectoryEntry {
                        key: header.key.clone(),
                        data_start: offset,
                        data_end: header.next_offset,
                        page_count: 1,
                        record_count: 1,
                        auxiliary_one: u64::from(document.length),
                        auxiliary_two: document.terms.len() as u64,
                    })?;
                    record_tenant(
                        &mut tenant_group,
                        &header.key.tenant,
                        document.length,
                        &mut entry_binding,
                        &mut tenant_count,
                    )?;
                    document_count = checked_add(document_count, 1, "document count")?;
                }
            }
            metrics.page_verified(encoded.len(), header.flags == COMPRESSED_FLAGS);
            checked_pages = checked_add(checked_pages, 1, "page count")?;
            offset = header.next_offset;
        }
        if let Some(group) = term_group.take() {
            finish_term(group, &mut entry_binding)?;
            term_count = checked_add(term_count, 1, "term count")?;
        }
        if let Some(group) = tenant_group.take() {
            finish_tenant(group, &mut entry_binding)?;
            tenant_count = checked_add(tenant_count, 1, "tenant count")?;
        }
        if offset != self.shape.file_bytes
            || checked_pages != self.shape.page_count
            || term_count != self.shape.term_count
            || document_count != self.shape.document_count
            || posting_relations != document_relations
        {
            return Err(corrupt(
                "data scrub totals or posting/document relations disagree",
            ));
        }
        Ok(DataScrubReport {
            binding: entry_binding,
            checked_pages,
            checked_bytes: self.shape.file_bytes - HEADER_BYTES as u64,
            document_count,
            term_count,
            tenant_count,
        })
    }
}

fn scan_term_page(
    group: &mut TermGroup,
    header: &PageHeader,
    decoded: &[u8],
    base_watermark: CommitSeq,
    relations: &mut PostingBinding,
) -> Result<()> {
    let mut reader = SliceReader::new(decoded);
    let mut page_first = None::<String>;
    let mut page_last = None::<String>;
    for _ in 0..header.record_count {
        let posting = decode_posting(&mut reader, false)?;
        if posting.source_commit > base_watermark
            || ResourceId::parse(posting.document_id.clone()).is_err()
            || group
                .last_document
                .as_ref()
                .is_some_and(|prior| prior >= &posting.document_id)
        {
            return Err(corrupt(
                "data posting identity, order, or watermark is invalid",
            ));
        }
        relations.push(
            &group.key.tenant,
            &group.key.value,
            &posting.document_id,
            posting.source_commit.0,
            posting.hit.document_length,
        )?;
        group.positions = checked_add(
            group.positions,
            posting.hit.frequency as u64,
            "position count",
        )?;
        group.records = checked_add(group.records, 1, "posting count")?;
        page_first.get_or_insert_with(|| posting.document_id.clone());
        page_last = Some(posting.document_id.clone());
        group.last_document = Some(posting.document_id);
    }
    reader.finish()?;
    if page_first.as_deref() != Some(header.first_id.as_str())
        || page_last.as_deref() != Some(header.last_id.as_str())
    {
        return Err(corrupt("data posting page fences disagree with records"));
    }
    group.pages = group
        .pages
        .checked_add(1)
        .ok_or_else(|| corrupt("data term page count overflows"))?;
    group.data_end = header.next_offset;
    Ok(())
}

fn finish_term(group: TermGroup, binding: &mut EntryBinding) -> Result<()> {
    if group.pages == 0 || group.records == 0 || group.positions == 0 {
        return Err(corrupt("data term extent is empty"));
    }
    binding.push(&DirectoryEntry {
        key: group.key,
        data_start: group.data_start,
        data_end: group.data_end,
        page_count: group.pages,
        record_count: group.records,
        auxiliary_one: group.records,
        auxiliary_two: group.positions,
    })
}

fn record_tenant(
    group: &mut Option<TenantGroup>,
    tenant: &str,
    document_length: u32,
    binding: &mut EntryBinding,
    tenant_count: &mut u64,
) -> Result<()> {
    if group.as_ref().is_some_and(|value| value.tenant != tenant) {
        let previous = group
            .take()
            .ok_or_else(|| corrupt("data tenant group is missing"))?;
        if previous.tenant.as_str() >= tenant {
            return Err(corrupt("data document tenants are not strictly ordered"));
        }
        finish_tenant(previous, binding)?;
        *tenant_count = checked_add(*tenant_count, 1, "tenant count")?;
    }
    let group = group.get_or_insert_with(|| TenantGroup {
        tenant: tenant.to_owned(),
        documents: 0,
        total_document_length: 0,
    });
    group.documents = checked_add(group.documents, 1, "tenant document count")?;
    group.total_document_length = checked_add(
        group.total_document_length,
        u64::from(document_length),
        "tenant document length",
    )?;
    Ok(())
}

fn finish_tenant(group: TenantGroup, binding: &mut EntryBinding) -> Result<()> {
    binding.push(&DirectoryEntry {
        key: EntryKey::tenant(&group.tenant),
        data_start: 0,
        data_end: 0,
        page_count: 0,
        record_count: group.documents,
        auxiliary_one: group.documents,
        auxiliary_two: group.total_document_length,
    })
}

fn checked_add(left: u64, right: u64, label: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| corrupt(format!("data scrub {label} overflows")))
}
