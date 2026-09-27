use std::cell::RefCell;
use std::fmt::Debug;
use std::io::Write;
use std::sync::Arc;

use cognivium_common::stream_io::{DigestWriter, DigestingWriter};
use cognivium_common::{Result, StableError};
use cognivium_index_api::quantization::{VectorQuantizationInput, VectorQuantizationSpec};
use cognivium_index_api::segmented_quantization::{
    ReplayableVectorSource, SegmentedVectorQuantizationModel, SegmentedVectorQuantizer,
};
use cognivium_index_api::{ArtifactFileEmitter, FormatVersion};

use crate::PagedVectorConfig;
use crate::build::external::final_data::FinalRouteLayout;
use crate::format::{
    DataPlan, MapRecordCursor, OrderedRecordCursor, QuantizedDataSummary, RouteStreamWriter,
    encode_page_route_header, maximum_quantized_data_bytes, route_location_digest,
    update_route_location_digest, write_quantized_data_cursor,
};
use crate::model::{DocumentKey, VectorRecord};

pub(crate) trait OrderedCursorFactory: Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn OrderedRecordCursor + '_>>;
}

#[derive(Debug)]
pub(crate) struct MapCursorFactory {
    records: Arc<std::collections::BTreeMap<DocumentKey, VectorRecord>>,
}

impl MapCursorFactory {
    pub(crate) fn new(records: Arc<std::collections::BTreeMap<DocumentKey, VectorRecord>>) -> Self {
        Self { records }
    }
}

impl OrderedCursorFactory for MapCursorFactory {
    fn open(&self) -> Result<Box<dyn OrderedRecordCursor + '_>> {
        Ok(Box::new(MapRecordCursor::new(&self.records)))
    }
}

pub(crate) struct CursorVectorSource<'a> {
    factory: &'a dyn OrderedCursorFactory,
    shape: VectorQuantizationInput,
}

impl<'a> CursorVectorSource<'a> {
    pub(crate) fn new(
        factory: &'a dyn OrderedCursorFactory,
        shape: VectorQuantizationInput,
    ) -> Self {
        Self { factory, shape }
    }
}

impl ReplayableVectorSource for CursorVectorSource<'_> {
    fn shape(&self) -> VectorQuantizationInput {
        self.shape
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        let mut cursor = self.factory.open()?;
        let mut ordinal = 0_u64;
        while cursor.advance()? {
            let (_, record) = cursor.current()?;
            visitor(ordinal, &record.vector)?;
            ordinal = ordinal
                .checked_add(1)
                .ok_or_else(|| limit("quantized source ordinal overflows"))?;
        }
        if ordinal != self.shape.vector_count {
            return Err(corrupt(
                "quantized replay source count disagrees with its shape",
            ));
        }
        Ok(())
    }
}

pub(crate) fn train_model(
    factory: &dyn OrderedCursorFactory,
    quantizer: &dyn SegmentedVectorQuantizer,
    spec: VectorQuantizationSpec,
    plan: DataPlan,
) -> Result<Vec<u8>> {
    let input = VectorQuantizationInput {
        vector_count: plan.record_count,
        vector_elements: plan
            .record_count
            .checked_mul(u64::from(spec.dimension))
            .ok_or_else(|| limit("quantized source element count overflows"))?,
    };
    quantizer.train_memory(spec, input)?;
    let mut source = CursorVectorSource::new(factory, input);
    let artifact = quantizer.train_model(spec, &mut source)?;
    quantizer.inspect_model(spec, &artifact)?;
    Ok(artifact)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QuantizedLayout {
    pub(crate) data: QuantizedDataSummary,
    pub(crate) data_digest: [u8; 32],
    pub(crate) route: FinalRouteLayout,
}

#[derive(Debug, Clone)]
pub(crate) struct QuantizedBuildContext {
    factory: Arc<dyn OrderedCursorFactory>,
    quantizer: Arc<dyn SegmentedVectorQuantizer>,
    model_artifact: Arc<Vec<u8>>,
    spec: VectorQuantizationSpec,
    plan: DataPlan,
    config: PagedVectorConfig,
}

impl QuantizedBuildContext {
    pub(crate) fn new(
        factory: Arc<dyn OrderedCursorFactory>,
        quantizer: Arc<dyn SegmentedVectorQuantizer>,
        model_artifact: Vec<u8>,
        spec: VectorQuantizationSpec,
        plan: DataPlan,
        config: &PagedVectorConfig,
    ) -> Result<Self> {
        quantizer.validate(spec)?;
        quantizer.inspect_model(spec, &model_artifact)?;
        Ok(Self {
            factory,
            quantizer,
            model_artifact: Arc::new(model_artifact),
            spec,
            plan,
            config: config.clone(),
        })
    }

    pub(crate) fn model_artifact(&self) -> Arc<Vec<u8>> {
        self.model_artifact.clone()
    }

    pub(crate) fn quantizer_format(&self) -> FormatVersion {
        self.quantizer.identity().format
    }

    pub(crate) fn quantizer_identity(
        &self,
    ) -> &cognivium_index_api::quantization::VectorQuantizerIdentity {
        self.quantizer.identity()
    }

    pub(crate) fn model_shape(
        &self,
    ) -> Result<cognivium_index_api::segmented_quantization::SegmentedQuantizationModelShape> {
        self.quantizer
            .inspect_model(self.spec, self.model_artifact.as_slice())
    }

    pub(crate) fn maximum_data_bytes(&self) -> Result<u64> {
        maximum_quantized_data_bytes(
            self.plan,
            &self.config,
            self.quantizer.capabilities().bits_per_dimension,
        )
    }

    fn model(&self) -> Result<Box<dyn SegmentedVectorQuantizationModel>> {
        self.quantizer
            .open_model(self.spec, self.model_artifact.as_slice())
    }

    pub(crate) fn plan_layout(&self) -> Result<QuantizedLayout> {
        let model = self.model()?;
        let mut data_output = DigestWriter::default();
        let mut route_output = DigestWriter::default();
        let route = RefCell::new(RouteStreamWriter::new(
            &mut route_output,
            self.config.directory_leaf_bytes,
        )?);
        let mut route_locations = route_location_digest();
        let mut cursor = self.factory.open()?;
        let data = write_quantized_data_cursor(
            cursor.as_mut(),
            self.plan,
            &self.config,
            model.as_ref(),
            &mut data_output,
            &mut |tenant, _, _| {
                let location = route.borrow_mut().finish_tenant(tenant)?;
                update_route_location_digest(&mut route_locations, tenant, location)
            },
            &mut |tenant, fence| route.borrow_mut().push(tenant, fence),
        )?;
        let route_summary = route.into_inner().finish()?;
        let (data_digest, data_bytes) = data_output.finish();
        let (node_digest, node_bytes) = route_output.finish();
        if data_bytes != data.file_bytes
            || node_bytes.checked_add(128) != Some(route_summary.file_bytes)
            || route_summary.entry_count != data.page_count
            || route_summary.tenant_count != data.tenant_count
        {
            return Err(corrupt("quantized layout byte or count receipt is invalid"));
        }
        Ok(QuantizedLayout {
            data,
            data_digest,
            route: FinalRouteLayout {
                summary: route_summary,
                node_digest,
                location_digest: *route_locations.finalize().as_bytes(),
            },
        })
    }
}

#[derive(Debug)]
pub(crate) struct QuantizedRouteEmitter {
    context: QuantizedBuildContext,
    expected: QuantizedLayout,
    summary: Option<FinalRouteLayout>,
}

impl QuantizedRouteEmitter {
    pub(crate) fn new(context: QuantizedBuildContext, expected: QuantizedLayout) -> Self {
        Self {
            context,
            expected,
            summary: None,
        }
    }

    pub(crate) fn summary(&self) -> Option<FinalRouteLayout> {
        self.summary
    }
}

impl ArtifactFileEmitter for QuantizedRouteEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.expected.route.summary.file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("quantized route emitter cannot be consumed twice"));
        }
        let header = encode_page_route_header(
            self.expected.route.summary,
            self.context.config.directory_leaf_bytes,
        )?;
        write_all(output, &header)?;
        let mut route_output = DigestingWriter::new(output);
        let mut data_output = DigestWriter::default();
        let route = RefCell::new(RouteStreamWriter::new(
            &mut route_output,
            self.context.config.directory_leaf_bytes,
        )?);
        let mut route_locations = route_location_digest();
        let model = self.context.model()?;
        let mut cursor = self.context.factory.open()?;
        let data = write_quantized_data_cursor(
            cursor.as_mut(),
            self.context.plan,
            &self.context.config,
            model.as_ref(),
            &mut data_output,
            &mut |tenant, _, _| {
                let location = route.borrow_mut().finish_tenant(tenant)?;
                update_route_location_digest(&mut route_locations, tenant, location)
            },
            &mut |tenant, fence| route.borrow_mut().push(tenant, fence),
        )?;
        let route_summary = route.into_inner().finish()?;
        let (data_digest, data_bytes) = data_output.finish();
        let (_, node_digest, node_bytes) = route_output.finish();
        let actual = QuantizedLayout {
            data,
            data_digest,
            route: FinalRouteLayout {
                summary: route_summary,
                node_digest,
                location_digest: *route_locations.finalize().as_bytes(),
            },
        };
        if actual != self.expected
            || data_bytes != actual.data.file_bytes
            || node_bytes.checked_add(header.len() as u64) != Some(actual.route.summary.file_bytes)
        {
            return Err(corrupt(
                "quantized route emission disagrees with its frozen layout",
            ));
        }
        self.summary = Some(actual.route);
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct QuantizedDataEmitter {
    context: QuantizedBuildContext,
    expected: QuantizedLayout,
    maximum_bytes: u64,
    summary: Option<QuantizedDataSummary>,
}

impl QuantizedDataEmitter {
    pub(crate) fn new(context: QuantizedBuildContext, expected: QuantizedLayout) -> Result<Self> {
        let maximum_bytes = context.maximum_data_bytes()?;
        if expected.data.file_bytes > maximum_bytes {
            return Err(corrupt("quantized data exceeds its declared bound"));
        }
        Ok(Self {
            context,
            expected,
            maximum_bytes,
            summary: None,
        })
    }

    pub(crate) fn summary(&self) -> Option<QuantizedDataSummary> {
        self.summary
    }
}

impl ArtifactFileEmitter for QuantizedDataEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("quantized data emitter cannot be consumed twice"));
        }
        let mut output = DigestingWriter::new(output);
        let model = self.context.model()?;
        let mut cursor = self.context.factory.open()?;
        let summary = write_quantized_data_cursor(
            cursor.as_mut(),
            self.context.plan,
            &self.context.config,
            model.as_ref(),
            &mut output,
            &mut |_, _, _| Ok(()),
            &mut |_, _| Ok(()),
        )?;
        let (_, digest, bytes) = output.finish();
        if summary != self.expected.data
            || digest != self.expected.data_digest
            || bytes != summary.file_bytes
        {
            return Err(corrupt(
                "quantized data emission disagrees with its frozen layout",
            ));
        }
        self.summary = Some(summary);
        Ok(())
    }
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|error| StableError::new("ARTIFACT_STREAM_IO", error.to_string()))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_QUANTIZED_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
