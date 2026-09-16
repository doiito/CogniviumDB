#[cfg_attr(not(test), allow(dead_code))]
mod algorithm;
#[cfg_attr(not(test), allow(dead_code))]
mod chunk;
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) mod final_control;
#[cfg_attr(not(test), allow(dead_code))]
mod final_readback;
#[cfg_attr(not(test), allow(dead_code))]
mod final_results;
#[cfg_attr(not(test), allow(dead_code))]
mod final_topology;
#[cfg_attr(not(test), allow(dead_code))]
mod final_vertices;
#[cfg_attr(not(test), allow(dead_code))]
mod job_budget;
#[cfg_attr(not(test), allow(dead_code))]
mod job_runner;
#[cfg_attr(not(test), allow(dead_code))]
mod join;
#[cfg_attr(not(test), allow(dead_code))]
mod merge;
#[cfg_attr(not(test), allow(dead_code))]
mod ordinal;
mod plan;
mod producer;
mod profile;
#[cfg_attr(not(test), allow(dead_code))]
mod proof;
#[cfg_attr(not(test), allow(dead_code))]
mod result_compactor;
#[cfg_attr(not(test), allow(dead_code))]
mod result_sink;
// The record codec is intentionally private until the following run/join
// slice wires every constructor into the external builder.
#[cfg_attr(not(test), allow(dead_code))]
mod record;
#[cfg_attr(not(test), allow(dead_code))]
mod run;
#[cfg_attr(not(test), allow(dead_code))]
mod tenant;
#[cfg_attr(not(test), allow(dead_code))]
mod transform;
#[cfg_attr(not(test), allow(dead_code))]
mod weighted_aggregate;
#[cfg_attr(not(test), allow(dead_code))]
mod weighted_level;
#[cfg_attr(not(test), allow(dead_code))]
mod weighted_merge;

pub(crate) use final_control::{ArtifactMetadataV2, ChecksumManifestV2};
pub(crate) use plan::{build_plan, build_profiled_plan};
pub(crate) use producer::PagedExternalBuilder;
pub(crate) use profile::GraphAnalyticsProfiler;
