//! Explicit opt-in base inspection, not a durable write or cached health result.
use crate::{
    adapter::CogniviumAdapter,
    retention_contract::{decimal_object, decode, generation, normalize_resource_limits},
};
use cognivium_client::{ClientError, RetentionScrubRequest};
use serde::Deserialize;
use serde_json::{Value, json};

mod schema;
pub(crate) use schema::definitions;
pub const RETENTION_SCRUB_TOOL: &str = "cognivium_retention_scrub";
const U64_FIELDS: &[&str] = &[
    "generation",
    "base_seq",
    "catalog_revision",
    "checked_artifacts",
    "checked_dependencies",
    "checked_pages",
    "checked_bytes",
    "examined_candidates",
    "logical_io_bytes",
    "device_read_bytes",
    "device_write_bytes",
    "device_metadata_operations",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    generation: String,
    #[serde(default = "empty_request")]
    request: Value,
}

fn empty_request() -> Value {
    json!({})
}

pub(crate) async fn dispatch(
    adapter: &CogniviumAdapter,
    arguments: Value,
) -> Result<Value, ClientError> {
    let args: Arguments = decode(arguments)?;
    let target = generation(&args.generation)?;
    let mut request = args.request;
    normalize_resource_limits(&mut request)?;
    let request: RetentionScrubRequest = decode(request)?;
    decimal_object(
        &adapter.scrub_retention_generation(target, &request).await?,
        U64_FIELDS,
    )
}
