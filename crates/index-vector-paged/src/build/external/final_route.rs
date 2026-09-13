use std::io::Write;
use std::sync::Arc;

use cognivium_common::stream_io::{DigestWriter, DigestingWriter};
use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_page_codec::PageCodecRuntime;

use crate::PagedVectorConfig;
use crate::build::external::final_data::{
    FinalDataLayout, FinalRouteLayout, write_final_data_routed,
};
use crate::build::external::run::RunSpec;
use crate::format::{DataPlan, encode_page_route_header};

#[derive(Debug)]
pub(crate) struct VerifiedFinalRouteEmitter {
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    plan: DataPlan,
    config: PagedVectorConfig,
    codecs: PageCodecRuntime,
    expected_data: FinalDataLayout,
    expected_route: FinalRouteLayout,
    summary: Option<FinalRouteLayout>,
}

impl VerifiedFinalRouteEmitter {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        plan: DataPlan,
        config: &PagedVectorConfig,
        codecs: &PageCodecRuntime,
        expected_data: FinalDataLayout,
        expected_route: FinalRouteLayout,
    ) -> Result<Self> {
        if expected_data.plan != plan
            || expected_route.summary.entry_count != expected_data.summary.page_count
            || expected_route.summary.tenant_count != expected_data.summary.tenant_count
        {
            return Err(contract("route emitter inputs disagree"));
        }
        Ok(Self {
            source,
            spec,
            plan,
            config: config.clone(),
            codecs: codecs.clone(),
            expected_data,
            expected_route,
            summary: None,
        })
    }

    pub(crate) fn summary(&self) -> Option<FinalRouteLayout> {
        self.summary
    }
}

impl ArtifactFileEmitter for VerifiedFinalRouteEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.expected_route.summary.file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("final route emitter cannot be consumed twice"));
        }
        let header = encode_page_route_header(
            self.expected_route.summary,
            self.config.directory_leaf_bytes,
        )?;
        output
            .write_all(&header)
            .map_err(|error| StableError::new("ARTIFACT_STREAM_IO", error.to_string()))?;
        let mut route_output = DigestingWriter::new(output);
        let mut data_output = DigestWriter::default();
        let (data, route, data_locations, route_locations) = write_final_data_routed(
            self.source.clone(),
            self.spec,
            self.plan,
            &self.config,
            &self.codecs,
            &mut data_output,
            &mut route_output,
            &mut |_, _| Ok(()),
        )?;
        let (data_digest, data_bytes) = data_output.finish();
        let (_, node_digest, node_bytes) = route_output.finish();
        let actual_data = FinalDataLayout {
            plan: self.plan,
            summary: data,
            data_digest,
            location_digest: data_locations,
        };
        let actual_route = FinalRouteLayout {
            summary: route,
            node_digest,
            location_digest: route_locations,
        };
        if actual_data != self.expected_data
            || actual_route != self.expected_route
            || data_bytes != data.file_bytes
            || node_bytes.checked_add(header.len() as u64) != Some(route.file_bytes)
        {
            return Err(corrupt(
                "final route emission disagrees with its frozen layout pass",
            ));
        }
        self.summary = Some(actual_route);
        Ok(())
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CORRUPT", message)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CONTRACT", message)
}
