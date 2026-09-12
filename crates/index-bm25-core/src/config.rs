use cognivium_common::{Digest, Result, StableError};
use cognivium_types::ProviderId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Bm25Config {
    pub analyzer_id: String,
    pub k1: f32,
    pub b: f32,
    pub max_documents: u64,
    pub max_positions_per_document: u32,
    pub max_overlay_documents: u64,
    pub max_query_terms: u32,
}

impl Default for Bm25Config {
    fn default() -> Self {
        Self {
            analyzer_id: "builtin.analyzer.unicode".into(),
            k1: 1.2,
            b: 0.75,
            max_documents: 10_000_000,
            max_positions_per_document: 1_000_000,
            max_overlay_documents: 100_000,
            max_query_terms: 1_024,
        }
    }
}

pub fn parse_config(bytes: &[u8]) -> Result<(Bm25Config, Vec<u8>, Digest)> {
    let config: Bm25Config = serde_json::from_slice(bytes)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    validate_config(&config)?;
    let canonical = serde_json::to_vec(&config)
        .map_err(|value| StableError::new("INVALID_INDEX_CONFIG", value.to_string()))?;
    let digest = Digest::blake3(&canonical);
    Ok((config, canonical, digest))
}

pub fn analyzer_id(config: &Bm25Config) -> Result<ProviderId> {
    ProviderId::parse(config.analyzer_id.clone())
        .map_err(|_| StableError::new("INVALID_INDEX_CONFIG", "analyzer_id is invalid"))
}

fn validate_config(config: &Bm25Config) -> Result<()> {
    if !config.k1.is_finite() || config.k1 <= 0.0 || config.k1 > 10.0 {
        return Err(StableError::new(
            "INVALID_INDEX_CONFIG",
            "k1 must be finite and within (0, 10]",
        ));
    }
    if !config.b.is_finite() || !(0.0..=1.0).contains(&config.b) {
        return Err(StableError::new(
            "INVALID_INDEX_CONFIG",
            "b must be finite and within [0, 1]",
        ));
    }
    if config.max_documents == 0
        || config.max_positions_per_document == 0
        || config.max_overlay_documents == 0
        || config.max_query_terms == 0
    {
        return Err(StableError::new(
            "INVALID_INDEX_CONFIG",
            "BM25 resource limits must be positive",
        ));
    }
    analyzer_id(config)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_is_canonical_and_strict() {
        let (_, canonical, digest) = parse_config(br#"{"k1":1.2,"b":0.75}"#).unwrap();
        assert_eq!(digest, Digest::blake3(&canonical));
        assert_eq!(parse_config(&canonical).unwrap().1, canonical);
        assert!(parse_config(br#"{"unknown":1}"#).is_err());
        assert!(parse_config(br#"{"k1":0}"#).is_err());
    }
}
