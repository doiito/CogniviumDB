use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildSink, ArtifactFileEmitter, ArtifactSetProducer, FormatVersion,
};

use crate::config::MAX_METADATA_BYTES;
use crate::format::{
    DataBuildSummary, build_page_routes, maximum_data_bytes, maximum_directory_bytes,
    maximum_directory_shape, maximum_routed_directory_bytes, plan_page_fences, write_data,
    write_directory, write_routed_directory,
};
use crate::model::{DocumentKey, VectorRecord};
use crate::{
    ArtifactMetadata, DATA_FILE, DIRECTORY_FILE, META_FILE, PAGE_ROUTE_FILE, PageRouteMetadata,
    PagedVectorConfig, PagedVectorResources,
};

#[derive(Debug)]
pub(crate) struct PagedArtifactProducer {
    records: Arc<BTreeMap<DocumentKey, VectorRecord>>,
    config: PagedVectorConfig,
    resources: PagedVectorResources,
    format: FormatVersion,
    maximum_total_bytes: u64,
}

impl PagedArtifactProducer {
    pub(crate) fn new(
        records: Arc<BTreeMap<DocumentKey, VectorRecord>>,
        config: PagedVectorConfig,
        resources: PagedVectorResources,
        format: FormatVersion,
    ) -> Result<Self> {
        let data = maximum_data_bytes(&records, &config)?;
        let routed = format.minor == 1;
        let directory = maximum_directory_for_records(&records, &config, routed)?;
        let route = if routed {
            let fences = plan_page_fences(&records, &config)?;
            build_page_routes(&fences, config.directory_leaf_bytes)?
                .bytes
                .len() as u64
        } else {
            0
        };
        let maximum_total_bytes = data
            .checked_add(directory)
            .and_then(|bytes| bytes.checked_add(route))
            .and_then(|bytes| bytes.checked_add(MAX_METADATA_BYTES as u64))
            .ok_or_else(|| limit("paged vector artifact maximum bytes overflow"))?;
        Ok(Self {
            records,
            config,
            resources,
            format,
            maximum_total_bytes,
        })
    }

    pub(crate) const fn maximum_total(&self) -> u64 {
        self.maximum_total_bytes
    }
}

impl ArtifactSetProducer for PagedArtifactProducer {
    fn file_count(&self) -> usize {
        if self.format.minor == 1 { 4 } else { 3 }
    }

    fn maximum_total_bytes(&self) -> u64 {
        self.maximum_total_bytes
    }

    fn produce(self: Box<Self>, sink: &mut dyn ArtifactBuildSink) -> Result<()> {
        let mut data_summary = None;
        let data_maximum = maximum_data_bytes(&self.records, &self.config)?;
        let mut data = DataEmitter {
            records: &self.records,
            config: &self.config,
            resources: &self.resources,
            maximum_bytes: data_maximum,
            summary: &mut data_summary,
        };
        let data_file = sink.write_file(DATA_FILE, &mut data)?;
        let summary = data_summary
            .take()
            .ok_or_else(|| corrupt("data emitter did not publish its summary"))?;
        if summary.file_bytes != data_file.bytes {
            return Err(corrupt(
                "data emitter byte count disagrees with artifact sink",
            ));
        }

        let (locations, page_route) = if self.format.minor == 1 {
            let route = build_page_routes(&summary.page_fences, self.config.directory_leaf_bytes)?;
            let locations = bind_route_locations(&summary.locations, &route.locations)?;
            let route_metadata = PageRouteMetadata {
                bytes: route.summary.file_bytes,
                nodes: route.summary.node_count,
                leaves: route.summary.leaf_count,
                entries: route.summary.entry_count,
                maximum_height: route.summary.maximum_height,
            };
            let mut emitter = RouteBytesEmitter { bytes: route.bytes };
            let file = sink.write_file(PAGE_ROUTE_FILE, &mut emitter)?;
            if file.bytes != route_metadata.bytes {
                return Err(corrupt("page route bytes disagree with artifact sink"));
            }
            (locations, Some(route_metadata))
        } else {
            (summary.locations.clone(), None)
        };
        let directory_maximum = if page_route.is_some() {
            maximum_routed_directory_bytes(&locations, &self.config)?
        } else {
            maximum_directory_bytes(&locations, &self.config)?
        };
        let mut directory_bytes = None;
        let mut directory = DirectoryEmitter {
            locations: &locations,
            config: &self.config,
            record_count: self.records.len() as u64,
            maximum_bytes: directory_maximum,
            emitted_bytes: &mut directory_bytes,
            routed: page_route.is_some(),
        };
        let directory_file = sink.write_file(DIRECTORY_FILE, &mut directory)?;
        if directory_bytes != Some(directory_file.bytes) {
            return Err(corrupt(
                "directory emitter byte count disagrees with artifact sink",
            ));
        }

        let metadata = ArtifactMetadata {
            format: self.format,
            config: self.config,
            vector_count: self.records.len() as u64,
            tenant_count: summary.locations.len() as u64,
            page_count: summary.page_count,
            directory_bytes: directory_file.bytes,
            data_bytes: data_file.bytes,
            raw_pages: summary.raw_pages,
            compressed_pages: summary.compressed_pages,
            page_route,
        };
        let bytes = serde_json::to_vec(&metadata)
            .map_err(|value| StableError::new("INDEX_FORMAT", value.to_string()))?;
        let mut metadata = BytesEmitter { bytes };
        sink.write_file(META_FILE, &mut metadata)?;
        Ok(())
    }
}

#[derive(Debug)]
struct DataEmitter<'a> {
    records: &'a BTreeMap<DocumentKey, VectorRecord>,
    config: &'a PagedVectorConfig,
    resources: &'a PagedVectorResources,
    maximum_bytes: u64,
    summary: &'a mut Option<DataBuildSummary>,
}

impl ArtifactFileEmitter for DataEmitter<'_> {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("data emitter cannot be consumed twice"));
        }
        *self.summary = Some(write_data(
            self.records,
            self.config,
            &self.resources.page_codecs,
            output,
        )?);
        Ok(())
    }
}

#[derive(Debug)]
struct DirectoryEmitter<'a> {
    locations: &'a [(String, crate::model::TenantLocation)],
    config: &'a PagedVectorConfig,
    record_count: u64,
    maximum_bytes: u64,
    emitted_bytes: &'a mut Option<u64>,
    routed: bool,
}

impl ArtifactFileEmitter for DirectoryEmitter<'_> {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.emitted_bytes.is_some() {
            return Err(corrupt("directory emitter cannot be consumed twice"));
        }
        *self.emitted_bytes = Some(if self.routed {
            write_routed_directory(self.locations, self.config, self.record_count, output)?
        } else {
            write_directory(self.locations, self.config, self.record_count, output)?
        });
        Ok(())
    }
}

#[derive(Debug)]
struct BytesEmitter {
    bytes: Vec<u8>,
}

#[derive(Debug)]
struct RouteBytesEmitter {
    bytes: Vec<u8>,
}

impl ArtifactFileEmitter for RouteBytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        output
            .write_all(&self.bytes)
            .map_err(|value| StableError::new("ARTIFACT_STREAM_IO", value.to_string()))
    }
}

impl ArtifactFileEmitter for BytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        MAX_METADATA_BYTES as u64
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        output
            .write_all(&self.bytes)
            .map_err(|value| StableError::new("ARTIFACT_STREAM_IO", value.to_string()))
    }
}

fn maximum_directory_for_records(
    records: &BTreeMap<DocumentKey, VectorRecord>,
    config: &PagedVectorConfig,
    routed: bool,
) -> Result<u64> {
    let mut entry_bytes = 0_u64;
    let mut tenants = 0_u64;
    let mut previous = None::<&str>;
    for key in records.keys() {
        if previous == Some(key.tenant.as_str()) {
            continue;
        }
        previous = Some(key.tenant.as_str());
        tenants = tenants
            .checked_add(1)
            .ok_or_else(|| limit("maximum directory tenant count overflow"))?;
        entry_bytes = entry_bytes
            .checked_add(68 + key.tenant.len() as u64 + if routed { 40 } else { 0 })
            .ok_or_else(|| limit("maximum directory bytes overflow"))?;
    }
    maximum_directory_shape(entry_bytes, tenants, config)
}

fn bind_route_locations(
    data: &[(String, crate::model::TenantLocation)],
    routes: &[(String, crate::model::RouteLocation)],
) -> Result<Vec<(String, crate::model::TenantLocation)>> {
    if data.len() != routes.len() {
        return Err(corrupt("data and page route tenant counts disagree"));
    }
    data.iter()
        .zip(routes)
        .map(|((tenant, location), (route_tenant, route))| {
            if tenant != route_tenant || location.page_count != route.entry_count {
                return Err(corrupt("data and page route tenant shapes disagree"));
            }
            let mut location = *location;
            location.route = Some(*route);
            Ok((tenant.clone(), location))
        })
        .collect()
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
