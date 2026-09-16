use std::sync::Arc;

use cognivium_common::Result as CommonResult;
use cognivium_index_api::IndexRegistry;
use cognivium_index_graph_analytics::{
    GraphAnalyticsIndexProvider, PagedGraphAnalyticsIndexProvider,
};
use cognivium_types::ProviderId;
use serde_json::{Map, Value};

use crate::error::{Error, Result};

pub(super) const EAGER_PROVIDER: &str = "builtin.graph.analytics";
pub(super) const PAGED_PROVIDER: &str = "builtin.graph.analytics.paged";

pub(super) fn register(registry: &IndexRegistry) -> CommonResult<()> {
    registry.register(Arc::new(GraphAnalyticsIndexProvider::new(
        ProviderId::parse(EAGER_PROVIDER)?,
    )))?;
    registry.register(Arc::new(PagedGraphAnalyticsIndexProvider::new(
        ProviderId::parse(PAGED_PROVIDER)?,
    )))
}

pub(super) fn supports(provider: &ProviderId) -> bool {
    matches!(provider.as_str(), EAGER_PROVIDER | PAGED_PROVIDER)
}

pub(super) fn bind_source_generation(
    config: &mut Value,
    provider: &ProviderId,
    source_generation: u64,
) -> Result<()> {
    let root = config.as_object_mut().ok_or_else(|| {
        Error::InvalidInput("graph analytics config must be a JSON object".into())
    })?;
    match provider.as_str() {
        EAGER_PROVIDER => {
            root.insert("source_generation".into(), Value::from(source_generation));
        }
        PAGED_PROVIDER => {
            let analytics = root
                .entry("analytics")
                .or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
                .ok_or_else(|| {
                    Error::InvalidInput(
                        "paged graph analytics config.analytics must be a JSON object".into(),
                    )
                })?;
            analytics.insert("source_generation".into(), Value::from(source_generation));
        }
        _ => {
            return Err(Error::InvalidInput(
                "provider is not compatible with graph analytics".into(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_generation_is_bound_at_each_provider_schema_location() {
        let mut eager = serde_json::json!({"source_generation": 1});
        bind_source_generation(&mut eager, &ProviderId::parse(EAGER_PROVIDER).unwrap(), 7).unwrap();
        assert_eq!(eager["source_generation"], 7);

        let mut paged = serde_json::json!({"analytics": {"source_generation": 1}});
        bind_source_generation(&mut paged, &ProviderId::parse(PAGED_PROVIDER).unwrap(), 9).unwrap();
        assert_eq!(paged["analytics"]["source_generation"], 9);
        assert!(paged.get("source_generation").is_none());
    }

    #[test]
    fn paged_binding_creates_analytics_but_rejects_wrong_shapes() {
        let provider = ProviderId::parse(PAGED_PROVIDER).unwrap();
        let mut empty = serde_json::json!({});
        bind_source_generation(&mut empty, &provider, 3).unwrap();
        assert_eq!(empty["analytics"]["source_generation"], 3);

        let mut bad_root = Value::Null;
        assert!(bind_source_generation(&mut bad_root, &provider, 3).is_err());
        let mut bad_analytics = serde_json::json!({"analytics": []});
        assert!(bind_source_generation(&mut bad_analytics, &provider, 3).is_err());
    }
}
