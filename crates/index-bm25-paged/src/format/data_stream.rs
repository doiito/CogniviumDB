use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_page_codec::{PageCodecEncoderPool, PageCodecRuntime};

use crate::PagedFullTextConfig;
use crate::build::external::record::{RunKey, RunValue};
use crate::build::external::run::{RunReader, RunSpec};
use crate::model::TenantStatistics;

use super::data::{EncodedPage, encode_document, encode_header, encode_page, encode_posting};
use super::directory::{DirectoryEntry, EntryKey, EntryKind};

const HEADER_BYTES: usize = 96;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DataStreamSummary {
    pub(crate) page_count: u64,
    pub(crate) raw_pages: u64,
    pub(crate) compressed_pages: u64,
    pub(crate) term_count: u64,
    pub(crate) document_count: u64,
    pub(crate) tenant_count: u64,
    pub(crate) directory_entry_count: u64,
    pub(crate) file_bytes: u64,
}

pub(crate) fn plan_data(
    reader: &mut RunReader,
    config: &PagedFullTextConfig,
    codecs: &PageCodecRuntime,
    entry: impl FnMut(DirectoryEntry) -> Result<()>,
) -> Result<DataStreamSummary> {
    stream_data(reader, config, codecs, None, entry)
}

#[derive(Debug)]
pub(crate) struct DataStreamEmitter {
    source: Arc<dyn ArtifactByteSource>,
    run_spec: RunSpec,
    config: PagedFullTextConfig,
    codecs: PageCodecRuntime,
    plan: DataStreamSummary,
    summary: Option<DataStreamSummary>,
}

impl DataStreamEmitter {
    pub(crate) fn new(
        source: Arc<dyn ArtifactByteSource>,
        run_spec: RunSpec,
        config: PagedFullTextConfig,
        codecs: PageCodecRuntime,
        plan: DataStreamSummary,
    ) -> Self {
        Self {
            source,
            run_spec,
            config,
            codecs,
            plan,
            summary: None,
        }
    }

    pub(crate) fn summary(&self) -> Option<DataStreamSummary> {
        self.summary
    }
}

impl ArtifactFileEmitter for DataStreamEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.plan.file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("stream data emitter cannot be consumed twice"));
        }
        let mut header = vec![0_u8; HEADER_BYTES];
        encode_header(
            &mut header,
            self.plan.page_count,
            self.plan.document_count,
            self.plan.term_count,
            self.plan.file_bytes,
            &self.config,
        )?;
        write_all(output, &header)?;
        let mut reader = RunReader::open(self.source.clone(), self.run_spec)?;
        let summary = stream_data(
            &mut reader,
            &self.config,
            &self.codecs,
            Some(output),
            |_| Ok(()),
        )?;
        if summary != self.plan {
            return Err(corrupt("stream data output changed after its layout pass"));
        }
        self.summary = Some(summary);
        Ok(())
    }
}

fn stream_data(
    reader: &mut RunReader,
    config: &PagedFullTextConfig,
    codecs: &PageCodecRuntime,
    mut output: Option<&mut dyn Write>,
    mut entry: impl FnMut(DirectoryEntry) -> Result<()>,
) -> Result<DataStreamSummary> {
    let mut state = StreamState::new(config, codecs);
    while let Some(record) = reader.next_record()? {
        match (record.key, record.value) {
            (
                RunKey::Posting {
                    tenant,
                    term,
                    document_id,
                },
                RunValue::Posting(posting),
            ) => {
                if state.saw_documents || posting.document_id != document_id {
                    return Err(corrupt("stream posting key or phase is invalid"));
                }
                state.push_posting(&tenant, &term, posting, &mut output, &mut entry)?;
            }
            (
                RunKey::Document {
                    tenant,
                    document_id,
                },
                RunValue::Document {
                    source_commit,
                    document,
                },
            ) => {
                state.finish_term(&mut output, &mut entry)?;
                state.saw_documents = true;
                if let Some(document) = document {
                    if document.source_commit != source_commit {
                        return Err(corrupt("stream document commits disagree"));
                    }
                    state.push_document(
                        &tenant,
                        &document_id,
                        document,
                        &mut output,
                        &mut entry,
                    )?;
                }
            }
            (RunKey::Directory { .. }, RunValue::Directory(_)) => {
                return Err(corrupt("data stream cannot contain directory records"));
            }
            _ => return Err(corrupt("stream run key and value kinds disagree")),
        }
    }
    state.finish_term(&mut output, &mut entry)?;
    state.finish_tenant(&mut entry)?;
    state.finish()
}

struct StreamState<'a> {
    config: &'a PagedFullTextConfig,
    encoders: PageCodecEncoderPool,
    offset: u64,
    page_count: u64,
    raw_pages: u64,
    compressed_pages: u64,
    term_count: u64,
    document_count: u64,
    tenant_count: u64,
    directory_entry_count: u64,
    term: Option<TermState>,
    tenant: Option<(String, TenantStatistics)>,
    saw_documents: bool,
}

struct TermState {
    tenant: String,
    term: String,
    start: u64,
    pages: u32,
    records: u64,
    positions: u64,
    payload: Vec<u8>,
    page_records: u32,
    first_id: String,
    last_id: String,
}

impl<'a> StreamState<'a> {
    fn new(config: &'a PagedFullTextConfig, codecs: &PageCodecRuntime) -> Self {
        Self {
            config,
            encoders: PageCodecEncoderPool::with_runtime(codecs.clone()),
            offset: HEADER_BYTES as u64,
            page_count: 0,
            raw_pages: 0,
            compressed_pages: 0,
            term_count: 0,
            document_count: 0,
            tenant_count: 0,
            directory_entry_count: 0,
            term: None,
            tenant: None,
            saw_documents: false,
        }
    }

    fn push_posting(
        &mut self,
        tenant: &str,
        term: &str,
        posting: crate::model::Posting,
        output: &mut Option<&mut dyn Write>,
        entry: &mut impl FnMut(DirectoryEntry) -> Result<()>,
    ) -> Result<()> {
        if self
            .term
            .as_ref()
            .is_some_and(|current| current.tenant != tenant || current.term != term)
        {
            self.finish_term(output, entry)?;
        }
        if self.term.is_none() {
            self.term = Some(TermState {
                tenant: tenant.to_owned(),
                term: term.to_owned(),
                start: self.offset,
                pages: 0,
                records: 0,
                positions: 0,
                payload: Vec::with_capacity(self.config.data_page_bytes),
                page_records: 0,
                first_id: String::new(),
                last_id: String::new(),
            });
        }
        let encoded = encode_posting(&posting)?;
        let must_flush = self.term.as_ref().is_some_and(|current| {
            !current.payload.is_empty()
                && current
                    .payload
                    .len()
                    .checked_add(encoded.len())
                    .is_none_or(|bytes| bytes > self.config.data_page_bytes)
        });
        if must_flush {
            self.flush_term_page(output)?;
        }
        let current = self.term.as_mut().expect("term state was initialized");
        if current.payload.is_empty() {
            current.first_id.clone_from(&posting.document_id);
        }
        current.last_id.clone_from(&posting.document_id);
        current.payload.extend_from_slice(&encoded);
        current.page_records = current
            .page_records
            .checked_add(1)
            .ok_or_else(|| limit("stream term page record count overflow"))?;
        current.records = current
            .records
            .checked_add(1)
            .ok_or_else(|| limit("stream term record count overflow"))?;
        current.positions = current
            .positions
            .checked_add(posting.positions.len() as u64)
            .ok_or_else(|| limit("stream term position count overflow"))?;
        Ok(())
    }

    fn flush_term_page(&mut self, output: &mut Option<&mut dyn Write>) -> Result<()> {
        let current = self
            .term
            .as_ref()
            .ok_or_else(|| corrupt("stream term state is missing"))?;
        if current.payload.is_empty() {
            return Ok(());
        }
        let page = encode_page(
            &mut self.encoders,
            self.config,
            EntryKind::Term,
            &current.tenant,
            &current.term,
            &current.first_id,
            &current.last_id,
            current.page_records,
            &current.payload,
            self.offset,
        )?;
        self.record_page(&page)?;
        if let Some(output) = output.as_deref_mut() {
            write_all(output, &page.bytes)?;
        }
        let current = self
            .term
            .as_mut()
            .ok_or_else(|| corrupt("stream term state disappeared"))?;
        current.pages = current
            .pages
            .checked_add(1)
            .ok_or_else(|| limit("stream term page count overflow"))?;
        current.payload.clear();
        current.page_records = 0;
        Ok(())
    }

    fn finish_term(
        &mut self,
        output: &mut Option<&mut dyn Write>,
        entry: &mut impl FnMut(DirectoryEntry) -> Result<()>,
    ) -> Result<()> {
        if self.term.is_none() {
            return Ok(());
        }
        self.flush_term_page(output)?;
        let current = self.term.take().expect("term state was checked");
        entry(DirectoryEntry {
            key: EntryKey::term(&current.tenant, &current.term),
            data_start: current.start,
            data_end: self.offset,
            page_count: current.pages,
            record_count: current.records,
            auxiliary_one: current.records,
            auxiliary_two: current.positions,
        })?;
        self.term_count = self
            .term_count
            .checked_add(1)
            .ok_or_else(|| limit("stream term count overflow"))?;
        self.directory_entry_count = self
            .directory_entry_count
            .checked_add(1)
            .ok_or_else(|| limit("stream directory entry count overflow"))?;
        Ok(())
    }

    fn push_document(
        &mut self,
        tenant: &str,
        document_id: &str,
        document: crate::model::IndexedDocument,
        output: &mut Option<&mut dyn Write>,
        entry: &mut impl FnMut(DirectoryEntry) -> Result<()>,
    ) -> Result<()> {
        self.switch_tenant(tenant, entry)?;
        let payload = encode_document(document_id, &document)?;
        let start = self.offset;
        let page = encode_page(
            &mut self.encoders,
            self.config,
            EntryKind::Document,
            tenant,
            document_id,
            document_id,
            document_id,
            1,
            &payload,
            start,
        )?;
        self.record_page(&page)?;
        if let Some(output) = output.as_deref_mut() {
            write_all(output, &page.bytes)?;
        }
        entry(DirectoryEntry {
            key: EntryKey::document(tenant, document_id),
            data_start: start,
            data_end: self.offset,
            page_count: 1,
            record_count: 1,
            auxiliary_one: u64::from(document.length),
            auxiliary_two: document.terms.len() as u64,
        })?;
        let (_, statistics) = self.tenant.as_mut().expect("tenant state was initialized");
        statistics.document_count = statistics
            .document_count
            .checked_add(1)
            .ok_or_else(|| limit("stream tenant document count overflow"))?;
        statistics.total_document_length = statistics
            .total_document_length
            .checked_add(u64::from(document.length))
            .ok_or_else(|| limit("stream tenant document length overflow"))?;
        self.document_count = self
            .document_count
            .checked_add(1)
            .ok_or_else(|| limit("stream document count overflow"))?;
        self.directory_entry_count = self
            .directory_entry_count
            .checked_add(1)
            .ok_or_else(|| limit("stream directory entry count overflow"))?;
        Ok(())
    }

    fn switch_tenant(
        &mut self,
        tenant: &str,
        entry: &mut impl FnMut(DirectoryEntry) -> Result<()>,
    ) -> Result<()> {
        if self
            .tenant
            .as_ref()
            .is_some_and(|(current, _)| current != tenant)
        {
            self.finish_tenant(entry)?;
        }
        self.tenant
            .get_or_insert_with(|| (tenant.to_owned(), TenantStatistics::default()));
        Ok(())
    }

    fn finish_tenant(
        &mut self,
        entry: &mut impl FnMut(DirectoryEntry) -> Result<()>,
    ) -> Result<()> {
        let Some((tenant, statistics)) = self.tenant.take() else {
            return Ok(());
        };
        entry(DirectoryEntry {
            key: EntryKey::tenant(&tenant),
            data_start: 0,
            data_end: 0,
            page_count: 0,
            record_count: statistics.document_count,
            auxiliary_one: statistics.document_count,
            auxiliary_two: statistics.total_document_length,
        })?;
        self.tenant_count = self
            .tenant_count
            .checked_add(1)
            .ok_or_else(|| limit("stream tenant count overflow"))?;
        self.directory_entry_count = self
            .directory_entry_count
            .checked_add(1)
            .ok_or_else(|| limit("stream directory entry count overflow"))?;
        Ok(())
    }

    fn record_page(&mut self, page: &EncodedPage) -> Result<()> {
        self.offset = self
            .offset
            .checked_add(page.bytes.len() as u64)
            .ok_or_else(|| limit("stream data offset overflow"))?;
        self.page_count = self
            .page_count
            .checked_add(1)
            .ok_or_else(|| limit("stream page count overflow"))?;
        if page.compressed {
            self.compressed_pages = self
                .compressed_pages
                .checked_add(1)
                .ok_or_else(|| limit("stream compressed page count overflow"))?;
        } else {
            self.raw_pages = self
                .raw_pages
                .checked_add(1)
                .ok_or_else(|| limit("stream raw page count overflow"))?;
        }
        Ok(())
    }

    fn finish(self) -> Result<DataStreamSummary> {
        if self.page_count > self.config.max_pages
            || self.document_count > self.config.bm25.max_documents
            || self.term_count > self.config.max_terms
            || self.tenant_count > self.config.max_tenants
        {
            return Err(limit("stream data exceeds configured shape limits"));
        }
        Ok(DataStreamSummary {
            page_count: self.page_count,
            raw_pages: self.raw_pages,
            compressed_pages: self.compressed_pages,
            term_count: self.term_count,
            document_count: self.document_count,
            tenant_count: self.tenant_count,
            directory_entry_count: self.directory_entry_count,
            file_bytes: self.offset,
        })
    }
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|error| StableError::new("PAGED_FULLTEXT_STREAM_IO", error.to_string()))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;

    use cognivium_types::CommitSeq;

    use super::*;
    use crate::build::external::record::RunRecord;
    use crate::build::external::run::RunEmitter;
    use crate::model::{IndexedDocument, Posting};

    #[derive(Debug)]
    struct BytesSource(Vec<u8>);

    impl ArtifactByteSource for BytesSource {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?,
            );
            Ok(())
        }
    }

    #[test]
    fn layout_and_stream_emit_are_identical_to_buffered_data() {
        let config = PagedFullTextConfig {
            data_page_bytes: 16 * 1024,
            ..PagedFullTextConfig::default()
        };
        let document = IndexedDocument {
            length: 4,
            source_commit: CommitSeq(7),
            terms: BTreeMap::from([("alpha".to_owned(), vec![0, 2])]),
        };
        let records = vec![
            RunRecord::posting(
                "tenant",
                "alpha",
                Posting {
                    document_id: "doc".to_owned(),
                    source_commit: CommitSeq(7),
                    document_length: 4,
                    positions: vec![0, 2],
                },
            ),
            RunRecord::document("tenant", "doc", Some(document.clone()), CommitSeq(7)),
        ];
        let spec = RunSpec {
            page_payload_bytes: config.data_page_bytes,
            maximum_record_bytes: config.max_document_metadata_bytes,
            snapshot: CommitSeq(7),
            config_digest: [3; 32],
        };
        let mut run = RunEmitter::from_records(spec, records).unwrap();
        let mut run_bytes = Vec::new();
        run.emit(&mut run_bytes).unwrap();
        let source = Arc::new(BytesSource(run_bytes)) as Arc<dyn ArtifactByteSource>;
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let mut reader = RunReader::open(source.clone(), spec).unwrap();
        let mut entries = Vec::new();
        let plan = plan_data(&mut reader, &config, &codecs, |entry| {
            entries.push(entry);
            Ok(())
        })
        .unwrap();
        assert_eq!(entries.len(), 3);
        let mut emitter =
            DataStreamEmitter::new(source, spec, config.clone(), codecs.clone(), plan);
        let mut streamed = Vec::new();
        emitter.emit(&mut streamed).unwrap();
        assert_eq!(emitter.summary(), Some(plan));

        let base = crate::model::build_base(BTreeMap::from([(
            crate::model::DocumentKey {
                tenant: "tenant".to_owned(),
                id: "doc".to_owned(),
            },
            document,
        )]))
        .unwrap();
        let buffered = super::super::data::build_data(&base, &config, &codecs).unwrap();
        assert_eq!(streamed, buffered.bytes);
        entries.sort_by(|left, right| left.key.cmp(&right.key));
        let mut buffered_entries = buffered.entries;
        buffered_entries.sort_by(|left, right| left.key.cmp(&right.key));
        assert_eq!(entries, buffered_entries);
    }
}
