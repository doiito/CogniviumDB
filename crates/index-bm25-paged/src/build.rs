use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{
    Analyzer, ArtifactBuildSink, ArtifactFileEmitter, ArtifactSetProducer, FormatVersion,
};
use serde::{Deserialize, Serialize};

use crate::config::MAX_METADATA_BYTES;
use crate::format::{
    build_data, build_directory, maximum_data_bytes, maximum_directory_bytes, verify_data_header,
};
use crate::model::MemoryBase;
use crate::{PagedFullTextConfig, PagedFullTextResources};

#[cfg(test)]
pub(crate) mod external;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ArtifactMetadata {
    pub(crate) format: FormatVersion,
    pub(crate) config: PagedFullTextConfig,
    pub(crate) analyzer_id: cognivium_types::ProviderId,
    pub(crate) analyzer_version: FormatVersion,
    pub(crate) analyzer_config_digest: Digest,
    pub(crate) document_count: u64,
    pub(crate) term_count: u64,
    pub(crate) tenant_count: u64,
    pub(crate) directory_entry_count: u64,
    pub(crate) page_count: u64,
    pub(crate) raw_pages: u64,
    pub(crate) compressed_pages: u64,
    pub(crate) directory_bytes: u64,
    pub(crate) data_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct PagedFullTextArtifactProducer {
    metadata: Vec<u8>,
    directory: Vec<u8>,
    data: Vec<u8>,
    maximum_total_bytes: u64,
}

impl PagedFullTextArtifactProducer {
    pub(crate) fn new(
        base: &Arc<MemoryBase>,
        config: &PagedFullTextConfig,
        resources: &PagedFullTextResources,
        format: FormatVersion,
        analyzer: &dyn Analyzer,
    ) -> Result<Self> {
        let data_maximum = maximum_data_bytes(base, config)?;
        let data = build_data(base, config, &resources.page_codecs)?;
        if data.bytes.len() as u64 > data_maximum {
            return Err(corrupt("data writer exceeded its declared maximum"));
        }
        verify_data_header(&data.bytes, config)?;
        let directory_entry_count = data.entries.len() as u64;
        let directory_maximum = maximum_directory_bytes(&data.entries, config)?;
        let directory = build_directory(data.entries, config)?;
        if directory.len() as u64 > directory_maximum {
            return Err(corrupt("directory writer exceeded its declared maximum"));
        }
        let metadata = ArtifactMetadata {
            format,
            config: config.clone(),
            analyzer_id: analyzer.analyzer_id(),
            analyzer_version: analyzer.version(),
            analyzer_config_digest: analyzer.config_digest(),
            document_count: data.document_count,
            term_count: data.term_count,
            tenant_count: data.tenant_count,
            directory_entry_count,
            page_count: data.page_count,
            raw_pages: data.raw_pages,
            compressed_pages: data.compressed_pages,
            directory_bytes: directory.len() as u64,
            data_bytes: data.bytes.len() as u64,
        };
        let metadata = serde_json::to_vec(&metadata)
            .map_err(|value| StableError::new("INDEX_FORMAT", value.to_string()))?;
        if metadata.len() > MAX_METADATA_BYTES {
            return Err(limit("paged full-text metadata exceeds byte limit"));
        }
        let maximum_total_bytes = metadata
            .len()
            .checked_add(directory.len())
            .and_then(|bytes| bytes.checked_add(data.bytes.len()))
            .ok_or_else(|| limit("artifact byte count overflow"))?
            as u64;
        if maximum_total_bytes > config.max_buffered_build_bytes {
            return Err(StableError::new(
                "INDEX_BUILD_REQUIRES_EXTERNAL",
                "paged full-text buffered artifact exceeds configured byte limit",
            ));
        }
        Ok(Self {
            metadata,
            directory,
            data: data.bytes,
            maximum_total_bytes,
        })
    }

    pub(crate) const fn maximum_total_bytes_value(&self) -> u64 {
        self.maximum_total_bytes
    }
}

impl ArtifactSetProducer for PagedFullTextArtifactProducer {
    fn file_count(&self) -> usize {
        3
    }

    fn maximum_total_bytes(&self) -> u64 {
        self.maximum_total_bytes
    }

    fn additional_owned_memory_bytes(&self) -> u64 {
        self.metadata
            .capacity()
            .saturating_add(self.directory.capacity())
            .saturating_add(self.data.capacity()) as u64
    }

    fn produce(self: Box<Self>, sink: &mut dyn ArtifactBuildSink) -> Result<()> {
        let mut data = BytesEmitter(self.data);
        sink.write_file(crate::DATA_FILE, &mut data)?;
        let mut directory = BytesEmitter(self.directory);
        sink.write_file(crate::DIRECTORY_FILE, &mut directory)?;
        let mut metadata = BytesEmitter(self.metadata);
        sink.write_file(crate::META_FILE, &mut metadata)?;
        Ok(())
    }
}

#[derive(Debug)]
struct BytesEmitter(Vec<u8>);

impl ArtifactFileEmitter for BytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.0.len() as u64
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        output
            .write_all(&self.0)
            .map_err(|value| StableError::new("ARTIFACT_STREAM_IO", value.to_string()))
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}
