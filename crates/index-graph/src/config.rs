use cognivium_common::{Digest, Result, StableError};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct GraphConfig {
    pub max_edges: u64,
    pub max_vertices: u64,
    pub max_adjacency_entries: u64,
    pub max_overlay_edges: u64,
    pub max_query_seeds: u32,
    pub max_query_hops: u8,
    pub max_relationship_type_bytes: u32,
}

impl Default for GraphConfig {
    fn default() -> Self {
        Self {
            max_edges: 10_000_000,
            max_vertices: 20_000_000,
            max_adjacency_entries: 20_000_000,
            max_overlay_edges: 100_000,
            max_query_seeds: 100_000,
            max_query_hops: 8,
            max_relationship_type_bytes: 1_024,
        }
    }
}

pub(crate) fn parse_config(bytes: &[u8]) -> Result<(GraphConfig, Vec<u8>, Digest)> {
    let config: GraphConfig = serde_json::from_slice(bytes)
        .map_err(|error| StableError::new("INVALID_INDEX_CONFIG", error.to_string()))?;
    validate_config(&config)?;
    let canonical = serde_json::to_vec(&config)
        .map_err(|error| StableError::new("INVALID_INDEX_CONFIG", error.to_string()))?;
    let digest = Digest::blake3(&canonical);
    Ok((config, canonical, digest))
}

fn validate_config(config: &GraphConfig) -> Result<()> {
    if config.max_edges == 0
        || config.max_edges > u64::from(u32::MAX)
        || config.max_vertices == 0
        || config.max_vertices > u64::from(u32::MAX)
        || config.max_adjacency_entries == 0
        || config.max_overlay_edges == 0
        || config.max_query_seeds == 0
        || config.max_query_hops == 0
        || config.max_query_hops > 32
        || config.max_relationship_type_bytes == 0
        || config.max_relationship_type_bytes > 4_096
    {
        return Err(StableError::new(
            "INVALID_INDEX_CONFIG",
            "graph configuration or resource limits are invalid",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_is_canonical_and_bounded() {
        let (_, first, digest) = parse_config(b"{}").unwrap();
        let (_, second, second_digest) = parse_config(&first).unwrap();
        assert_eq!(first, second);
        assert_eq!(digest, second_digest);
        assert!(parse_config(br#"{"max_query_hops":0}"#).is_err());
        assert!(parse_config(br#"{"unknown":1}"#).is_err());
    }
}
