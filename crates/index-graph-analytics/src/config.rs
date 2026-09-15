use std::collections::BTreeSet;

use cognivium_common::{Digest, Result, StableError};
use cognivium_graph_analytics_api::{
    CentralityKind, CentralityMode, CommunityConfig, PageRankConfig, SimilarityMetric,
};
use cognivium_page_codec::PageCodecKey;
use cognivium_types::TenantId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AnalyticsConfig {
    pub source_generation: u64,
    pub valid_at: i64,
    pub relationship_types: BTreeSet<String>,
    pub max_vertices: u64,
    pub max_edges: u64,
    pub max_result_rows: u64,
    pub max_jobs: u16,
    pub max_query_rows: u32,
    pub max_build_millis: u64,
    pub page_bytes: u32,
    pub codec: CodecChoice,
    pub jobs: Vec<JobConfig>,
}

impl Default for AnalyticsConfig {
    fn default() -> Self {
        Self {
            source_generation: 1,
            valid_at: 0,
            relationship_types: BTreeSet::new(),
            max_vertices: 10_000_000,
            max_edges: 50_000_000,
            max_result_rows: 100_000_000,
            max_jobs: 64,
            max_query_rows: 10_000,
            max_build_millis: 3_600_000,
            page_bytes: 64 * 1024,
            codec: CodecChoice::Lz4,
            jobs: vec![
                JobConfig::PageRank {
                    job_id: "pagerank".into(),
                    config: PageRankConfig::default(),
                },
                JobConfig::WeaklyConnectedComponents {
                    job_id: "wcc".into(),
                },
                JobConfig::Louvain {
                    job_id: "louvain".into(),
                    config: CommunityConfig::default(),
                },
                JobConfig::Leiden {
                    job_id: "leiden".into(),
                    config: CommunityConfig::default(),
                },
                JobConfig::Centrality {
                    job_id: "total-degree".into(),
                    kind: CentralityKind::TotalDegree,
                    mode: CentralityMode::Exact,
                },
            ],
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CodecChoice {
    Raw,
    Lz4,
    Zstd,
}

impl CodecChoice {
    pub(crate) const fn key(self) -> PageCodecKey {
        match self {
            Self::Raw => PageCodecKey::raw(),
            Self::Lz4 => PageCodecKey::lz4_fast(),
            Self::Zstd => PageCodecKey::zstd_level1(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "algorithm", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum JobConfig {
    PageRank {
        job_id: String,
        #[serde(default)]
        config: PageRankConfig,
    },
    PersonalizedPageRank {
        job_id: String,
        tenant: String,
        #[serde(default)]
        config: PageRankConfig,
        seeds: Vec<NamedWeight>,
    },
    WeaklyConnectedComponents {
        job_id: String,
    },
    Louvain {
        job_id: String,
        #[serde(default)]
        config: CommunityConfig,
    },
    Leiden {
        job_id: String,
        #[serde(default)]
        config: CommunityConfig,
    },
    Centrality {
        job_id: String,
        kind: CentralityKind,
        mode: CentralityMode,
    },
    Similarity {
        job_id: String,
        tenant: String,
        metric: SimilarityMetric,
        pairs: Vec<NamedPair>,
    },
}

impl JobConfig {
    pub(crate) fn id(&self) -> &str {
        match self {
            Self::PageRank { job_id, .. }
            | Self::PersonalizedPageRank { job_id, .. }
            | Self::WeaklyConnectedComponents { job_id }
            | Self::Louvain { job_id, .. }
            | Self::Leiden { job_id, .. }
            | Self::Centrality { job_id, .. }
            | Self::Similarity { job_id, .. } => job_id,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct NamedWeight {
    pub vertex: String,
    pub weight: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct NamedPair {
    pub left: String,
    pub right: String,
}

pub(crate) fn parse(bytes: &[u8]) -> Result<(AnalyticsConfig, Vec<u8>, Digest)> {
    let config: AnalyticsConfig = serde_json::from_slice(bytes)
        .map_err(|error| StableError::new("INVALID_INDEX_CONFIG", error.to_string()))?;
    validate(&config)?;
    let canonical = serde_json::to_vec(&config)
        .map_err(|error| StableError::new("INVALID_INDEX_CONFIG", error.to_string()))?;
    let digest = Digest::blake3(&canonical);
    Ok((config, canonical, digest))
}

pub(crate) fn validate(config: &AnalyticsConfig) -> Result<()> {
    if config.source_generation == 0
        || config.max_vertices == 0
        || config.max_vertices > u64::from(u32::MAX)
        || config.max_edges == 0
        || config.max_result_rows == 0
        || config.max_jobs == 0
        || config.max_jobs > 256
        || config.jobs.is_empty()
        || config.jobs.len() > usize::from(config.max_jobs)
        || config.max_query_rows == 0
        || config.max_query_rows > 100_000
        || !(1_000..=86_400_000).contains(&config.max_build_millis)
        || !(16 * 1024..=1024 * 1024).contains(&config.page_bytes)
        || config
            .relationship_types
            .iter()
            .any(|value| value.is_empty() || value.len() > 4_096)
    {
        return Err(invalid("analytics limits or filters are invalid"));
    }
    let mut ids = BTreeSet::new();
    for job in &config.jobs {
        let id = job.id();
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
            || !ids.insert(id)
        {
            return Err(invalid("analytics job IDs must be unique stable tokens"));
        }
        validate_job(job)?;
    }
    Ok(())
}

fn validate_job(job: &JobConfig) -> Result<()> {
    match job {
        JobConfig::PersonalizedPageRank { tenant, seeds, .. } => {
            validate_tenant(tenant)?;
            if seeds.is_empty()
                || seeds.len() > 1_000_000
                || seeds.iter().any(|seed| {
                    seed.vertex.is_empty()
                        || seed.vertex.len() > 4_096
                        || !seed.weight.is_finite()
                        || seed.weight <= 0.0
                })
            {
                return Err(invalid("PPR seeds are invalid"));
            }
        }
        JobConfig::Similarity { tenant, pairs, .. } => {
            validate_tenant(tenant)?;
            if pairs.is_empty()
                || pairs.len() > 1_000_000
                || pairs.iter().any(|pair| {
                    pair.left.is_empty()
                        || pair.right.is_empty()
                        || pair.left.len() > 4_096
                        || pair.right.len() > 4_096
                })
            {
                return Err(invalid("similarity pairs are invalid"));
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_tenant(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 4_096 || TenantId::parse(value).is_err() {
        Err(invalid("analytics tenant is invalid"))
    } else {
        Ok(())
    }
}

fn invalid(message: &str) -> StableError {
    StableError::new("INVALID_INDEX_CONFIG", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_canonical_and_unknown_fields_fail() {
        let (_, first, digest) = parse(b"{}").unwrap();
        let (_, second, second_digest) = parse(&first).unwrap();
        assert_eq!(first, second);
        assert_eq!(digest, second_digest);
        assert!(parse(br#"{"unknown":true}"#).is_err());
    }
}
