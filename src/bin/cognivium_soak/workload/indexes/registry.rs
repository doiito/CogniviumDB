use cognivium_soak_certification::WorkloadPlan;
use serde_json::{Value, json};

use crate::error::{AppError, Result};

const MAXIMUM_ROTATION_SLOTS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IndexConfigProfile {
    PagedFullText,
    PagedVector,
    Empty,
    LearnedSparseRuntime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IndexOracle {
    ClaimFullText,
    ClaimVector,
    ClaimGraph,
    GraphAnalytics,
    Resource,
    MemoryFullText,
    MemoryTemporal,
    LearnedSparse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IndexLifecycleSpec {
    pub slot: u8,
    pub index_id: &'static str,
    pub provider: &'static str,
    pub config: IndexConfigProfile,
    pub oracle: IndexOracle,
    pub persistent_artifact: bool,
}

const ROTATION: [IndexLifecycleSpec; 8] = [
    IndexLifecycleSpec {
        slot: 0,
        index_id: "claim-fulltext",
        provider: "builtin.bm25.paged",
        config: IndexConfigProfile::PagedFullText,
        oracle: IndexOracle::ClaimFullText,
        persistent_artifact: true,
    },
    IndexLifecycleSpec {
        slot: 1,
        index_id: "claim-vector",
        provider: "builtin.vector.paged-exact",
        config: IndexConfigProfile::PagedVector,
        oracle: IndexOracle::ClaimVector,
        persistent_artifact: true,
    },
    IndexLifecycleSpec {
        slot: 2,
        index_id: "claim-graph",
        provider: "builtin.graph.csr-csc",
        config: IndexConfigProfile::Empty,
        oracle: IndexOracle::ClaimGraph,
        persistent_artifact: true,
    },
    IndexLifecycleSpec {
        slot: 3,
        index_id: "claim-graph-analytics",
        provider: "builtin.graph.analytics.paged",
        config: IndexConfigProfile::Empty,
        oracle: IndexOracle::GraphAnalytics,
        persistent_artifact: true,
    },
    IndexLifecycleSpec {
        slot: 4,
        index_id: "resource-current",
        provider: "builtin.scalar",
        config: IndexConfigProfile::Empty,
        oracle: IndexOracle::Resource,
        persistent_artifact: false,
    },
    IndexLifecycleSpec {
        slot: 5,
        index_id: "memory-fulltext",
        provider: "builtin.bm25.paged",
        config: IndexConfigProfile::PagedFullText,
        oracle: IndexOracle::MemoryFullText,
        persistent_artifact: true,
    },
    IndexLifecycleSpec {
        slot: 6,
        index_id: "memory-temporal",
        provider: "builtin.scalar",
        config: IndexConfigProfile::Empty,
        oracle: IndexOracle::MemoryTemporal,
        persistent_artifact: false,
    },
    IndexLifecycleSpec {
        slot: 7,
        index_id: "claim-sparse",
        provider: "builtin.sparse.paged",
        config: IndexConfigProfile::LearnedSparseRuntime,
        oracle: IndexOracle::LearnedSparse,
        persistent_artifact: true,
    },
];

pub(super) fn select(sequence: u64, period: u32) -> Result<&'static IndexLifecycleSpec> {
    validate_registry()?;
    if period == 0 {
        return Err(AppError::invalid("index lifecycle period must be nonzero"));
    }
    let ordinal = sequence
        .checked_add(1)
        .ok_or_else(|| AppError::limit("index lifecycle sequence overflows"))?;
    if !ordinal.is_multiple_of(u64::from(period)) {
        return Err(AppError::corrupt(
            "index lifecycle selected outside its immutable cadence",
        ));
    }
    let completed = ordinal / u64::from(period);
    let slot = usize::try_from((completed - 1) % ROTATION.len() as u64)
        .map_err(|_| AppError::limit("index lifecycle slot exceeds this architecture"))?;
    Ok(&ROTATION[slot])
}

pub(super) fn provider_config(spec: &IndexLifecycleSpec, workload: &WorkloadPlan) -> Result<Value> {
    let maximum_candidates = workload.max_query_scan_rows.max(1);
    match spec.config {
        IndexConfigProfile::PagedFullText => Ok(json!({
            "data_page_bytes": 16 * 1024,
            "directory_leaf_bytes": 16 * 1024,
            "max_document_metadata_bytes": 64 * 1024 * 1024,
            "compression": "adaptive_lz4_fast",
            "max_query_io_bytes": 2_u64 * 1024 * 1024 * 1024,
            "max_query_candidates": maximum_candidates,
            "max_apply_io_bytes": 64_u64 * 1024 * 1024,
            "max_buffered_build_bytes": 512_u64 * 1024 * 1024,
            "max_documents": maximum_candidates,
            "max_positions_per_document": 100_000
        })),
        IndexConfigProfile::PagedVector => Ok(json!({
            "dimension": workload.embedding_dimensions,
            "data_page_bytes": 32 * 1024,
            "directory_leaf_bytes": 16 * 1024,
            "compression": "adaptive_lz4_fast"
        })),
        IndexConfigProfile::Empty => Ok(json!({})),
        IndexConfigProfile::LearnedSparseRuntime => Err(AppError::invalid(
            "learned-sparse lifecycle slot requires a verified runtime-bound provider config",
        )),
    }
}

fn validate_registry() -> Result<()> {
    if ROTATION.is_empty() || ROTATION.len() > MAXIMUM_ROTATION_SLOTS {
        return Err(AppError::corrupt(
            "index lifecycle registry size is outside its bound",
        ));
    }
    for (ordinal, spec) in ROTATION.iter().enumerate() {
        if usize::from(spec.slot) != ordinal
            || spec.index_id.is_empty()
            || spec.provider.is_empty()
            || ROTATION[..ordinal]
                .iter()
                .any(|prior| prior.index_id == spec.index_id || prior.slot == spec.slot)
        {
            return Err(AppError::corrupt(
                "index lifecycle registry is not canonical and unique",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::cli::{Cli, Command};
    use crate::profile;

    fn workload() -> WorkloadPlan {
        let cli = Cli::try_parse_from([
            "cognivium-soak",
            "init",
            "--control-root",
            "/control",
            "--database-root",
            "/database",
            "--backup-root",
            "/backup",
            "--restore-root",
            "/restore",
            "--revision",
            "0123456789012345678901234567890123456789",
            "--profile",
            "production-complete",
        ])
        .unwrap();
        let Command::Init(args) = cli.command else {
            panic!("expected init command");
        };
        profile::build_workload(&args).unwrap()
    }

    #[test]
    fn rotation_is_unique_stable_and_wraps() {
        assert_eq!(ROTATION.len(), 8);
        let period = 4;
        let selected = (0..ROTATION.len())
            .map(|ordinal| {
                select((ordinal as u64 + 1) * u64::from(period) - 1, period)
                    .unwrap()
                    .index_id
            })
            .collect::<Vec<_>>();
        assert_eq!(
            selected,
            vec![
                "claim-fulltext",
                "claim-vector",
                "claim-graph",
                "claim-graph-analytics",
                "resource-current",
                "memory-fulltext",
                "memory-temporal",
                "claim-sparse",
            ]
        );
        assert_eq!(select(35, period).unwrap().index_id, "claim-fulltext");
        assert!(select(0, period).is_err());
        assert!(select(u64::MAX, period).is_err());
    }

    #[test]
    fn configs_are_workload_bound_and_sparse_fails_closed() {
        let workload = workload();
        let fulltext = provider_config(&ROTATION[0], &workload).unwrap();
        assert_eq!(fulltext["max_documents"], workload.max_query_scan_rows);
        let vector = provider_config(&ROTATION[1], &workload).unwrap();
        assert_eq!(vector["dimension"], workload.embedding_dimensions);
        assert!(provider_config(&ROTATION[7], &workload).is_err());
    }
}
