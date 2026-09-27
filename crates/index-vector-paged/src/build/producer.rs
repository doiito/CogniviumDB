use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildSink, ArtifactFileEmitter, ArtifactSetProducer, FormatVersion,
};

use crate::build::quantized::{
    MapCursorFactory, QuantizedBuildContext, QuantizedDataEmitter, QuantizedRouteEmitter,
    train_model,
};
use crate::config::MAX_METADATA_BYTES;
use crate::format::{
    DataBuildSummary, DataPlanAccumulator, build_page_routes, maximum_data_bytes,
    maximum_directory_bytes, maximum_directory_shape, maximum_routed_directory_bytes,
    plan_page_fences, write_data, write_directory, write_routed_directory,
};
use crate::model::{DocumentKey, VectorRecord};
use crate::{
    ArtifactMetadata, CandidateQuantizationMetadata, DATA_FILE, DIRECTORY_FILE, META_FILE,
    PAGE_ROUTE_FILE, PageRouteMetadata, PagedVectorConfig, PagedVectorResources, QUANT_DATA_FILE,
    QUANT_DIRECTORY_FILE, QUANT_MODEL_FILE, QUANT_ROUTE_FILE,
};

#[derive(Debug)]
pub(crate) struct PagedArtifactProducer {
    records: Arc<BTreeMap<DocumentKey, VectorRecord>>,
    config: PagedVectorConfig,
    resources: PagedVectorResources,
    format: FormatVersion,
    maximum_total_bytes: u64,
    quantized: Option<QuantizedBuildContext>,
}

impl PagedArtifactProducer {
    pub(crate) fn new(
        records: Arc<BTreeMap<DocumentKey, VectorRecord>>,
        config: PagedVectorConfig,
        resources: PagedVectorResources,
        format: FormatVersion,
    ) -> Result<Self> {
        let data = maximum_data_bytes(&records, &config)?;
        let routed = format.minor >= 1;
        let directory = maximum_directory_for_records(&records, &config, routed)?;
        let route = if routed {
            let fences = plan_page_fences(&records, &config)?;
            build_page_routes(&fences, config.directory_leaf_bytes)?
                .bytes
                .len() as u64
        } else {
            0
        };
        let quantized = if let Some(candidate) = &config.candidate_quantization {
            if format.minor != 2 {
                return Err(limit(
                    "candidate quantization requires paged vector format 1.2",
                ));
            }
            let mut planner = DataPlanAccumulator::new(&config);
            for key in records.keys() {
                planner.push(key)?;
            }
            let plan = planner.finish()?;
            let quantizer = resources
                .segmented_quantizers
                .quantizer(&candidate.provider()?)?;
            let spec = candidate.spec(&config);
            let factory = Arc::new(MapCursorFactory::new(records.clone()));
            let model = train_model(factory.as_ref(), quantizer.as_ref(), spec, plan)?;
            Some(QuantizedBuildContext::new(
                factory, quantizer, model, spec, plan, &config,
            )?)
        } else {
            None
        };
        let quantized_bytes = if let Some(context) = &quantized {
            context
                .maximum_data_bytes()?
                .checked_add(context.model_artifact().len() as u64)
                .and_then(|value| value.checked_add(directory))
                .and_then(|value| value.checked_add(route))
                .ok_or_else(|| limit("quantized artifact maximum bytes overflow"))?
        } else {
            0
        };
        let maximum_total_bytes = data
            .checked_add(directory)
            .and_then(|bytes| bytes.checked_add(route))
            .and_then(|bytes| bytes.checked_add(quantized_bytes))
            .and_then(|bytes| bytes.checked_add(MAX_METADATA_BYTES as u64))
            .ok_or_else(|| limit("paged vector artifact maximum bytes overflow"))?;
        Ok(Self {
            records,
            config,
            resources,
            format,
            maximum_total_bytes,
            quantized,
        })
    }

    pub(crate) const fn maximum_total(&self) -> u64 {
        self.maximum_total_bytes
    }
}

impl ArtifactSetProducer for PagedArtifactProducer {
    fn file_count(&self) -> usize {
        let base = if self.format.minor >= 1 { 4 } else { 3 };
        base + usize::from(self.quantized.is_some()) * 4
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

        let (locations, page_route) = if self.format.minor >= 1 {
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

        let candidate_quantization = if let Some(context) = self.quantized {
            let expected_route = page_route
                .as_ref()
                .ok_or_else(|| corrupt("quantized build has no exact page route"))?;
            let layout = context.plan_layout()?;
            if layout.route.summary.file_bytes != expected_route.bytes
                || layout.route.summary.node_count != expected_route.nodes
                || layout.route.summary.leaf_count != expected_route.leaves
                || layout.route.summary.entry_count != expected_route.entries
                || layout.route.summary.maximum_height != expected_route.maximum_height
                || layout.data.page_count != summary.page_count
                || layout.data.record_count != self.records.len() as u64
            {
                return Err(corrupt(
                    "quantized and exact page-route topologies disagree",
                ));
            }
            let model_shape = context.model_shape()?;
            let model_bytes = context.model_artifact();
            let mut model = RouteBytesEmitter {
                bytes: model_bytes.as_ref().clone(),
            };
            let model_file = sink.write_file(QUANT_MODEL_FILE, &mut model)?;

            let mut route = QuantizedRouteEmitter::new(context.clone(), layout.clone());
            let route_file = sink.write_file(QUANT_ROUTE_FILE, &mut route)?;
            let route_summary = route
                .summary()
                .ok_or_else(|| corrupt("quantized route emitter returned no summary"))?;
            if route_file.bytes != route_summary.summary.file_bytes {
                return Err(corrupt("quantized route byte count disagrees"));
            }

            let mut data = QuantizedDataEmitter::new(context.clone(), layout)?;
            let data_file = sink.write_file(QUANT_DATA_FILE, &mut data)?;
            let data_summary = data
                .summary()
                .ok_or_else(|| corrupt("quantized data emitter returned no summary"))?;
            if data_file.bytes != data_summary.file_bytes {
                return Err(corrupt("quantized data byte count disagrees"));
            }

            let mut quant_directory_bytes = None;
            let mut quant_directory = DirectoryEmitter {
                locations: &locations,
                config: &self.config,
                record_count: self.records.len() as u64,
                maximum_bytes: maximum_routed_directory_bytes(&locations, &self.config)?,
                emitted_bytes: &mut quant_directory_bytes,
                routed: true,
            };
            let quant_directory_file =
                sink.write_file(QUANT_DIRECTORY_FILE, &mut quant_directory)?;
            if quant_directory_bytes != Some(quant_directory_file.bytes) {
                return Err(corrupt("quantized directory byte count disagrees"));
            }
            Some(CandidateQuantizationMetadata {
                provider_id: context.quantizer_identity().provider_id.as_str().to_owned(),
                provider_format: context.quantizer_format(),
                model_digest: model_shape.model_digest,
                model_bytes: model_file.bytes,
                directory_bytes: quant_directory_file.bytes,
                route: PageRouteMetadata {
                    bytes: route_summary.summary.file_bytes,
                    nodes: route_summary.summary.node_count,
                    leaves: route_summary.summary.leaf_count,
                    entries: route_summary.summary.entry_count,
                    maximum_height: route_summary.summary.maximum_height,
                },
                data_bytes: data_file.bytes,
                page_count: data_summary.page_count,
            })
        } else {
            None
        };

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
            candidate_quantization,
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
