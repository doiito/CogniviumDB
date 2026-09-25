use std::io::Write;
use std::sync::Arc;

use cognivium_common::Result;
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};

use crate::PagedSparseConfig;
use crate::document_directory::{
    DocumentDirectoryEntry, DocumentLeafDescriptor, document_entry_encoded_bytes,
    encode_document_directory_prefix, encode_document_leaf_page,
};
use crate::posting_page::{
    PagedWeightedPosting, PostingPageIdentity, encode_posting_page, posting_page_chain_crc,
    posting_page_overhead, posting_record_encoded_bytes,
};
use crate::term_directory::{
    PostingExtent, TermDirectoryEntry, TermKey, TermLeafDescriptor, encode_term_directory_prefix,
    encode_term_leaf_page, term_entry_encoded_bytes,
};

use super::run::{RunKey, RunReader, RunSpec, RunValue};
use super::{corrupt, io_error, limit};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FinalShape {
    pub(crate) documents: u64,
    pub(crate) terms: u64,
    pub(crate) postings: u64,
    pub(crate) pages: u64,
    pub(crate) total_sparse_entries: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PostingSummary {
    pub(crate) bytes: u64,
    pub(crate) postings: u64,
    pub(crate) pages: u64,
    pub(crate) terms: u64,
}

#[derive(Debug)]
struct DocumentPlan {
    leaves: Vec<DocumentLeafDescriptor>,
    prefix: Vec<u8>,
    file_bytes: u64,
    documents: u64,
    total_entries: u64,
}

#[derive(Debug)]
pub(crate) struct DocumentEmitter {
    source: Option<Arc<dyn ArtifactByteSource>>,
    spec: RunSpec,
    config: PagedSparseConfig,
    plan: DocumentPlan,
    emitted: bool,
}

impl DocumentEmitter {
    pub(crate) fn new(
        source: Option<Arc<dyn ArtifactByteSource>>,
        spec: RunSpec,
        config: PagedSparseConfig,
    ) -> Result<Self> {
        let plan = plan_documents(source.clone(), spec, &config)?;
        Ok(Self {
            source,
            spec,
            config,
            plan,
            emitted: false,
        })
    }

    pub(crate) fn shape(&self) -> (u64, u64) {
        (self.plan.documents, self.plan.total_entries)
    }
}

impl ArtifactFileEmitter for DocumentEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.config.build.documents.maximum_directory_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.emitted {
            return Err(corrupt("sparse document emitter cannot be consumed twice"));
        }
        self.emitted = true;
        write_all(output, &self.plan.prefix)?;
        let Some(source) = self.source.clone() else {
            return if self.plan.leaves.is_empty() {
                Ok(())
            } else {
                Err(corrupt("sparse empty document plan contains leaves"))
            };
        };
        let mut leaves = DocumentLeafCursor::new(source, self.spec, &self.config)?;
        let mut ordinal = 0_usize;
        while let Some((bytes, descriptor)) = leaves.next_leaf()? {
            if self.plan.leaves.get(ordinal) != Some(&descriptor) {
                return Err(corrupt("sparse document layout changed during emission"));
            }
            write_all(output, &bytes)?;
            ordinal += 1;
        }
        if ordinal != self.plan.leaves.len() {
            return Err(corrupt(
                "sparse document leaf count changed during emission",
            ));
        }
        Ok(())
    }
}

fn plan_documents(
    source: Option<Arc<dyn ArtifactByteSource>>,
    spec: RunSpec,
    config: &PagedSparseConfig,
) -> Result<DocumentPlan> {
    let Some(source) = source else {
        let (prefix, file_bytes) =
            encode_document_directory_prefix(&[], 0, 0, config.build.documents)?;
        return Ok(DocumentPlan {
            leaves: Vec::new(),
            prefix,
            file_bytes,
            documents: 0,
            total_entries: 0,
        });
    };
    let mut cursor = DocumentLeafCursor::new(source, spec, config)?;
    let mut leaves = Vec::new();
    let mut documents = 0_u64;
    let mut total_entries = 0_u64;
    while let Some((_, descriptor)) = cursor.next_leaf()? {
        documents = documents
            .checked_add(u64::from(descriptor.entry_count))
            .ok_or_else(|| limit("sparse document count overflows"))?;
        total_entries = total_entries
            .checked_add(descriptor.sparse_entry_count)
            .ok_or_else(|| limit("sparse document entry total overflows"))?;
        leaves.push(descriptor);
    }
    let (prefix, file_bytes) = encode_document_directory_prefix(
        &leaves,
        documents,
        total_entries,
        config.build.documents,
    )?;
    Ok(DocumentPlan {
        leaves,
        prefix,
        file_bytes,
        documents,
        total_entries,
    })
}

#[derive(Debug)]
struct DocumentLeafCursor {
    entries: DocumentEntryCursor,
    limits: crate::DocumentDirectoryLimits,
    pending: Option<DocumentDirectoryEntry>,
    ordinal: u64,
}

impl DocumentLeafCursor {
    fn new(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        config: &PagedSparseConfig,
    ) -> Result<Self> {
        Ok(Self {
            entries: DocumentEntryCursor::new(source, spec, config.external.read_window_bytes)?,
            limits: config.build.documents,
            pending: None,
            ordinal: 0,
        })
    }

    fn next_leaf(&mut self) -> Result<Option<(Vec<u8>, DocumentLeafDescriptor)>> {
        let mut entries = Vec::new();
        let mut payload = 0_usize;
        loop {
            let next = match self.pending.take() {
                Some(entry) => Some(entry),
                None => self.entries.next_entry()?,
            };
            let Some(entry) = next else {
                break;
            };
            let bytes = document_entry_encoded_bytes(&entry)?;
            if 48_usize
                .checked_add(bytes)
                .is_none_or(|value| value > self.limits.leaf_page_bytes as usize)
            {
                return Err(limit(
                    "one sparse document directory entry cannot fit a leaf",
                ));
            }
            if !entries.is_empty()
                && 48_usize
                    .checked_add(payload)
                    .and_then(|value| value.checked_add(bytes))
                    .is_none_or(|value| value > self.limits.leaf_page_bytes as usize)
            {
                self.pending = Some(entry);
                break;
            }
            payload = payload
                .checked_add(bytes)
                .ok_or_else(|| limit("sparse document leaf payload overflows"))?;
            entries.push(entry);
        }
        if entries.is_empty() {
            return Ok(None);
        }
        let result = encode_document_leaf_page(&entries, self.ordinal, self.limits)?;
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .ok_or_else(|| limit("sparse document leaf ordinal overflows"))?;
        Ok(Some(result))
    }
}

#[derive(Debug)]
struct DocumentEntryCursor {
    reader: RunReader,
    done: bool,
}

impl DocumentEntryCursor {
    fn new(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        read_window_bytes: u32,
    ) -> Result<Self> {
        Ok(Self {
            reader: RunReader::open(source, spec, read_window_bytes)?,
            done: false,
        })
    }

    fn next_entry(&mut self) -> Result<Option<DocumentDirectoryEntry>> {
        if self.done {
            return Ok(None);
        }
        let Some(record) = self.reader.next_record()? else {
            self.done = true;
            return Ok(None);
        };
        match (record.key, record.value) {
            (
                RunKey::Document(key),
                RunValue::Document {
                    source_commit,
                    sparse_entry_count,
                    sparse_digest,
                },
            ) => Ok(Some(DocumentDirectoryEntry {
                key,
                source_commit,
                sparse_entry_count,
                sparse_digest,
            })),
            (RunKey::Posting(_, _), RunValue::Posting(_)) => {
                self.done = true;
                Ok(None)
            }
            _ => Err(corrupt("sparse document run tags disagree")),
        }
    }
}

#[derive(Debug)]
pub(crate) struct PostingsEmitter {
    source: Option<Arc<dyn ArtifactByteSource>>,
    spec: RunSpec,
    config: PagedSparseConfig,
    summary: Option<PostingSummary>,
}

impl PostingsEmitter {
    pub(crate) fn new(
        source: Option<Arc<dyn ArtifactByteSource>>,
        spec: RunSpec,
        config: PagedSparseConfig,
    ) -> Self {
        Self {
            source,
            spec,
            config,
            summary: None,
        }
    }

    pub(crate) fn summary(&self) -> Option<PostingSummary> {
        self.summary
    }
}

impl ArtifactFileEmitter for PostingsEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.config.build.postings.maximum_postings_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("sparse postings emitter cannot be consumed twice"));
        }
        let Some(source) = self.source.clone() else {
            self.summary = Some(PostingSummary::default());
            return Ok(());
        };
        let mut pages = PostingPageCursor::new(source, self.spec, &self.config)?;
        let mut summary = PostingSummary::default();
        let mut previous_term = None;
        while let Some(page) = pages.next_page()? {
            write_all(output, &page.bytes)?;
            summary.bytes = summary
                .bytes
                .checked_add(page.bytes.len() as u64)
                .ok_or_else(|| limit("sparse postings bytes overflow"))?;
            summary.postings = summary
                .postings
                .checked_add(page.posting_count as u64)
                .ok_or_else(|| limit("sparse posting count overflows"))?;
            summary.pages = summary
                .pages
                .checked_add(1)
                .ok_or_else(|| limit("sparse posting page count overflows"))?;
            if previous_term.as_ref() != Some(&page.key) {
                summary.terms = summary
                    .terms
                    .checked_add(1)
                    .ok_or_else(|| limit("sparse term count overflows"))?;
                previous_term = Some(page.key);
            }
        }
        if summary.bytes > self.config.build.postings.maximum_postings_bytes
            || summary.postings > self.config.build.postings.maximum_total_postings
            || summary.terms > self.config.build.postings.maximum_terms
            || summary.pages > self.config.build.meta.maximum_pages
        {
            return Err(limit("sparse postings output exceeds configured limits"));
        }
        self.summary = Some(summary);
        Ok(())
    }
}

#[derive(Debug)]
struct TermPlan {
    leaves: Vec<TermLeafDescriptor>,
    prefix: Vec<u8>,
    file_bytes: u64,
    summary: PostingSummary,
}

#[derive(Debug)]
pub(crate) struct TermEmitter {
    source: Option<Arc<dyn ArtifactByteSource>>,
    spec: RunSpec,
    config: PagedSparseConfig,
    plan: TermPlan,
    emitted: bool,
}

impl TermEmitter {
    pub(crate) fn new(
        source: Option<Arc<dyn ArtifactByteSource>>,
        spec: RunSpec,
        config: PagedSparseConfig,
    ) -> Result<Self> {
        let plan = plan_terms(source.clone(), spec, &config)?;
        Ok(Self {
            source,
            spec,
            config,
            plan,
            emitted: false,
        })
    }

    pub(crate) fn summary(&self) -> PostingSummary {
        self.plan.summary
    }
}

impl ArtifactFileEmitter for TermEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.config.build.postings.directory.maximum_directory_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.emitted {
            return Err(corrupt("sparse term emitter cannot be consumed twice"));
        }
        self.emitted = true;
        write_all(output, &self.plan.prefix)?;
        let Some(source) = self.source.clone() else {
            return if self.plan.leaves.is_empty() {
                Ok(())
            } else {
                Err(corrupt("sparse empty term plan contains leaves"))
            };
        };
        let mut leaves = TermLeafCursor::new(source, self.spec, &self.config)?;
        let mut ordinal = 0_usize;
        while let Some((bytes, descriptor)) = leaves.next_leaf()? {
            if self.plan.leaves.get(ordinal) != Some(&descriptor) {
                return Err(corrupt("sparse term layout changed during emission"));
            }
            write_all(output, &bytes)?;
            ordinal += 1;
        }
        if ordinal != self.plan.leaves.len() {
            return Err(corrupt("sparse term leaf count changed during emission"));
        }
        Ok(())
    }
}

fn plan_terms(
    source: Option<Arc<dyn ArtifactByteSource>>,
    spec: RunSpec,
    config: &PagedSparseConfig,
) -> Result<TermPlan> {
    let Some(source) = source else {
        let (prefix, file_bytes) =
            encode_term_directory_prefix(&[], 0, 0, config.build.postings.directory)?;
        return Ok(TermPlan {
            leaves: Vec::new(),
            prefix,
            file_bytes,
            summary: PostingSummary::default(),
        });
    };
    let mut cursor = TermLeafCursor::new(source, spec, config)?;
    let mut leaves = Vec::new();
    let mut terms = 0_u64;
    let mut postings = 0_u64;
    let mut pages = 0_u64;
    let mut postings_bytes = 0_u64;
    while let Some((_, descriptor)) = cursor.next_leaf()? {
        terms = terms
            .checked_add(u64::from(descriptor.entry_count))
            .ok_or_else(|| limit("sparse term count overflows"))?;
        postings_bytes = postings_bytes.max(descriptor.last_posting_end);
        leaves.push(descriptor);
    }
    let mut extents = TermExtentCursor::new(PostingPageCursor::new(
        cursor.entries.pages_source(),
        spec,
        config,
    )?);
    while let Some(entry) = extents.next_entry()? {
        postings = postings
            .checked_add(u64::from(entry.extent.posting_count))
            .ok_or_else(|| limit("sparse posting count overflows"))?;
        pages = pages
            .checked_add(u64::from(entry.extent.page_count))
            .ok_or_else(|| limit("sparse posting page count overflows"))?;
    }
    if terms > config.build.postings.maximum_terms
        || postings > config.build.postings.maximum_total_postings
        || pages > config.build.meta.maximum_pages
        || postings_bytes > config.build.postings.maximum_postings_bytes
    {
        return Err(limit("sparse term layout exceeds configured limits"));
    }
    let (prefix, file_bytes) = encode_term_directory_prefix(
        &leaves,
        terms,
        postings_bytes,
        config.build.postings.directory,
    )?;
    Ok(TermPlan {
        leaves,
        prefix,
        file_bytes,
        summary: PostingSummary {
            bytes: postings_bytes,
            postings,
            pages,
            terms,
        },
    })
}

#[derive(Debug)]
struct TermLeafCursor {
    entries: TermExtentCursor,
    limits: crate::TermDirectoryLimits,
    pending: Option<TermDirectoryEntry>,
    ordinal: u64,
}

impl TermLeafCursor {
    fn new(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        config: &PagedSparseConfig,
    ) -> Result<Self> {
        Ok(Self {
            entries: TermExtentCursor::new(PostingPageCursor::new(source, spec, config)?),
            limits: config.build.postings.directory,
            pending: None,
            ordinal: 0,
        })
    }

    fn next_leaf(&mut self) -> Result<Option<(Vec<u8>, TermLeafDescriptor)>> {
        let mut entries = Vec::new();
        let mut payload = 0_usize;
        loop {
            let next = match self.pending.take() {
                Some(entry) => Some(entry),
                None => self.entries.next_entry()?,
            };
            let Some(entry) = next else {
                break;
            };
            let bytes = term_entry_encoded_bytes(&entry)?;
            if 48_usize
                .checked_add(bytes)
                .is_none_or(|value| value > self.limits.leaf_page_bytes as usize)
            {
                return Err(limit("one sparse term entry cannot fit a leaf"));
            }
            if !entries.is_empty()
                && 48_usize
                    .checked_add(payload)
                    .and_then(|value| value.checked_add(bytes))
                    .is_none_or(|value| value > self.limits.leaf_page_bytes as usize)
            {
                self.pending = Some(entry);
                break;
            }
            payload = payload
                .checked_add(bytes)
                .ok_or_else(|| limit("sparse term leaf payload overflows"))?;
            entries.push(entry);
        }
        if entries.is_empty() {
            return Ok(None);
        }
        let result = encode_term_leaf_page(&entries, self.ordinal, self.limits)?;
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .ok_or_else(|| limit("sparse term leaf ordinal overflows"))?;
        Ok(Some(result))
    }
}

#[derive(Debug)]
struct EncodedPostingPage {
    key: TermKey,
    bytes: Vec<u8>,
    posting_count: u32,
    first_resource: cognivium_types::ResourceId,
    last_resource: cognivium_types::ResourceId,
    page_ordinal: u64,
    previous_page_crc: u32,
}

#[derive(Debug)]
struct PostingRecordCursor {
    source: Arc<dyn ArtifactByteSource>,
    reader: RunReader,
}

impl PostingRecordCursor {
    fn new(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        read_window_bytes: u32,
    ) -> Result<Self> {
        Ok(Self {
            reader: RunReader::open(source.clone(), spec, read_window_bytes)?,
            source,
        })
    }

    fn next_posting(&mut self) -> Result<Option<(TermKey, PagedWeightedPosting)>> {
        loop {
            let Some(record) = self.reader.next_record()? else {
                return Ok(None);
            };
            match (record.key, record.value) {
                (RunKey::Document(_), RunValue::Document { .. }) => continue,
                (RunKey::Posting(key, resource), RunValue::Posting(posting)) => {
                    if resource != posting.resource_id {
                        return Err(corrupt("sparse posting run key disagrees with value"));
                    }
                    return Ok(Some((key, posting)));
                }
                _ => return Err(corrupt("sparse posting run tags disagree")),
            }
        }
    }
}

#[derive(Debug)]
struct PostingPageCursor {
    records: PostingRecordCursor,
    limits: crate::PostingPageLimits,
    pending: Option<(TermKey, PagedWeightedPosting)>,
    page_ordinal: u64,
    previous_page_crc: u32,
    previous_term: Option<TermKey>,
}

impl PostingPageCursor {
    fn new(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        config: &PagedSparseConfig,
    ) -> Result<Self> {
        Ok(Self {
            records: PostingRecordCursor::new(source, spec, config.external.read_window_bytes)?,
            limits: config.build.postings.page,
            pending: None,
            page_ordinal: 0,
            previous_page_crc: 0,
            previous_term: None,
        })
    }

    fn source(&self) -> Arc<dyn ArtifactByteSource> {
        self.records.source.clone()
    }

    fn next_page(&mut self) -> Result<Option<EncodedPostingPage>> {
        let first = match self.pending.take() {
            Some(value) => Some(value),
            None => self.records.next_posting()?,
        };
        let Some((key, first_posting)) = first else {
            return Ok(None);
        };
        let continuation = self.previous_term.as_ref() == Some(&key);
        let identity = PostingPageIdentity {
            tenant: key.tenant.clone(),
            term_id: key.term_id,
            page_ordinal: self.page_ordinal,
            previous_page_crc: self.previous_page_crc,
            continuation,
        };
        let mut encoded_bytes = posting_page_overhead(&identity)?;
        let mut postings = Vec::new();
        let mut next = Some((key.clone(), first_posting));
        while let Some((next_key, posting)) = next.take() {
            if next_key != key {
                self.pending = Some((next_key, posting));
                break;
            }
            let bytes = posting_record_encoded_bytes(&posting)?;
            if !postings.is_empty()
                && (postings.len() >= self.limits.maximum_records as usize
                    || encoded_bytes
                        .checked_add(bytes)
                        .is_none_or(|value| value > self.limits.maximum_page_bytes as usize))
            {
                self.pending = Some((next_key, posting));
                break;
            }
            encoded_bytes = encoded_bytes
                .checked_add(bytes)
                .ok_or_else(|| limit("sparse posting page bytes overflow"))?;
            postings.push(posting);
            next = self.records.next_posting()?;
        }
        let bytes = encode_posting_page(&identity, &postings, self.limits)?;
        let first_resource = postings
            .first()
            .ok_or_else(|| corrupt("sparse posting page is unexpectedly empty"))?
            .resource_id
            .clone();
        let last_resource = postings
            .last()
            .ok_or_else(|| corrupt("sparse posting page is unexpectedly empty"))?
            .resource_id
            .clone();
        let posting_count = postings.len() as u32;
        let page_ordinal = self.page_ordinal;
        let previous_page_crc = self.previous_page_crc;
        self.previous_page_crc = posting_page_chain_crc(&bytes);
        self.page_ordinal = self
            .page_ordinal
            .checked_add(1)
            .ok_or_else(|| limit("sparse posting page ordinal overflows"))?;
        self.previous_term = Some(key.clone());
        Ok(Some(EncodedPostingPage {
            key,
            bytes,
            posting_count,
            first_resource,
            last_resource,
            page_ordinal,
            previous_page_crc,
        }))
    }
}

#[derive(Debug)]
struct TermExtentCursor {
    pages: PostingPageCursor,
    pending: Option<EncodedPostingPage>,
    offset: u64,
}

impl TermExtentCursor {
    fn new(pages: PostingPageCursor) -> Self {
        Self {
            pages,
            pending: None,
            offset: 0,
        }
    }

    fn pages_source(&self) -> Arc<dyn ArtifactByteSource> {
        self.pages.source()
    }

    fn next_entry(&mut self) -> Result<Option<TermDirectoryEntry>> {
        let first = match self.pending.take() {
            Some(page) => Some(page),
            None => self.pages.next_page()?,
        };
        let Some(first) = first else {
            return Ok(None);
        };
        let key = first.key.clone();
        let extent_offset = self.offset;
        let first_page_ordinal = first.page_ordinal;
        let first_previous_page_crc = first.previous_page_crc;
        let first_resource_id = first.first_resource.clone();
        let mut last_resource_id = first.last_resource.clone();
        let mut length = first.bytes.len() as u64;
        let mut posting_count = first.posting_count;
        let mut page_count = 1_u32;
        self.offset = self
            .offset
            .checked_add(first.bytes.len() as u64)
            .ok_or_else(|| limit("sparse posting extent offset overflows"))?;
        while let Some(page) = self.pages.next_page()? {
            if page.key != key {
                self.pending = Some(page);
                break;
            }
            length = length
                .checked_add(page.bytes.len() as u64)
                .ok_or_else(|| limit("sparse posting extent length overflows"))?;
            posting_count = posting_count
                .checked_add(page.posting_count)
                .ok_or_else(|| limit("sparse term posting count overflows"))?;
            page_count = page_count
                .checked_add(1)
                .ok_or_else(|| limit("sparse term page count overflows"))?;
            last_resource_id = page.last_resource;
            self.offset = self
                .offset
                .checked_add(page.bytes.len() as u64)
                .ok_or_else(|| limit("sparse posting extent offset overflows"))?;
        }
        Ok(Some(TermDirectoryEntry {
            key,
            extent: PostingExtent {
                offset: extent_offset,
                length,
                posting_count,
                page_count,
                first_page_ordinal,
                first_previous_page_crc,
                first_resource_id,
                last_resource_id,
            },
        }))
    }
}

pub(crate) fn final_shape(documents: &DocumentEmitter, terms: &TermEmitter) -> Result<FinalShape> {
    let (document_count, total_sparse_entries) = documents.shape();
    let posting = terms.summary();
    if posting.postings != total_sparse_entries {
        return Err(corrupt("sparse document and posting totals disagree"));
    }
    Ok(FinalShape {
        documents: document_count,
        terms: posting.terms,
        postings: posting.postings,
        pages: posting.pages,
        total_sparse_entries,
    })
}

pub(crate) fn verify_emitted_lengths(
    documents: &DocumentEmitter,
    document_bytes: u64,
    terms: &TermEmitter,
    term_bytes: u64,
    postings: &PostingsEmitter,
    posting_bytes: u64,
) -> Result<()> {
    let posting = postings
        .summary()
        .ok_or_else(|| corrupt("sparse postings emitter returned no summary"))?;
    if document_bytes != documents.plan.file_bytes
        || term_bytes != terms.plan.file_bytes
        || posting_bytes != posting.bytes
        || posting != terms.summary()
    {
        return Err(corrupt("sparse final emitters disagree with their plans"));
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct BytesEmitter {
    bytes: Vec<u8>,
    maximum_bytes: u64,
}

impl BytesEmitter {
    pub(crate) fn new(bytes: Vec<u8>, maximum_bytes: u64) -> Self {
        Self {
            bytes,
            maximum_bytes,
        }
    }
}

impl ArtifactFileEmitter for BytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        write_all(output, &self.bytes)
    }
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output.write_all(bytes).map_err(io_error)
}
