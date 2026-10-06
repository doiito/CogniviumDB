use cognivium_soak_certification::{
    IndexMaintenanceLayout, IndexMaintenanceSchedule, SoakPlan, WorkloadPlan,
};
use cogniviumdb::config::LearnedSparseConfigDocument;
use serde_json::{Value, json};

use crate::error::{AppError, Result};

const MAXIMUM_ROTATION_SLOTS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexConfigProfile {
    PagedFullText,
    PagedVector,
    ClaimGraph,
    PagedGraphAnalytics,
    ScalarV1,
    LearnedSparseRuntime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexOracle {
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
pub(crate) struct IndexLifecycleSpec {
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
        config: IndexConfigProfile::ClaimGraph,
        oracle: IndexOracle::ClaimGraph,
        persistent_artifact: true,
    },
    IndexLifecycleSpec {
        slot: 3,
        index_id: "claim-graph-analytics",
        provider: "builtin.graph.analytics.paged",
        config: IndexConfigProfile::PagedGraphAnalytics,
        oracle: IndexOracle::GraphAnalytics,
        persistent_artifact: true,
    },
    IndexLifecycleSpec {
        slot: 4,
        index_id: "resource-current",
        provider: "builtin.scalar",
        config: IndexConfigProfile::ScalarV1,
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
        config: IndexConfigProfile::ScalarV1,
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct IndexConfigContext<'a> {
    pub claim_graph_generation: Option<u64>,
    pub learned_sparse: Option<&'a LearnedSparseConfigDocument>,
}

#[cfg(test)]
pub(crate) fn select(sequence: u64, period: u32) -> Result<&'static IndexLifecycleSpec> {
    if period == 0 {
        return Err(AppError::invalid("index lifecycle period must be nonzero"));
    }
    let slot = rotation_layout()?
        .schedule(sequence, period, 0)?
        .ordinary_slot()
        .ok_or_else(|| {
            AppError::corrupt("index lifecycle selected outside its immutable cadence")
        })?;
    Ok(&ROTATION[usize::from(slot)])
}

pub(crate) fn maintenance_schedule(
    sequence: u64,
    workload: &WorkloadPlan,
) -> Result<IndexMaintenanceSchedule> {
    Ok(rotation_layout()?.schedule(
        sequence,
        workload.index_every_windows,
        workload.graph_maintenance_every_windows,
    )?)
}

pub(crate) fn slot_count() -> Result<u64> {
    u64::try_from(specs()?.len()).map_err(|_| AppError::limit("index slot count exceeds u64"))
}

pub(crate) fn spec_for_slot(slot: u8) -> Result<&'static IndexLifecycleSpec> {
    specs()?
        .get(usize::from(slot))
        .ok_or_else(|| AppError::corrupt("planned index slot is outside the registry"))
}

fn rotation_layout() -> Result<IndexMaintenanceLayout> {
    validate_registry()?;
    let unique_slot = |oracle| {
        let mut matches = ROTATION.iter().filter(|spec| spec.oracle == oracle);
        let slot = matches
            .next()
            .map(|spec| spec.slot)
            .ok_or_else(|| AppError::corrupt("index lifecycle dependency slot is missing"))?;
        if matches.next().is_some() {
            return Err(AppError::corrupt(
                "index lifecycle dependency slot is duplicated",
            ));
        }
        Ok(slot)
    };
    Ok(IndexMaintenanceLayout::new(
        u8::try_from(ROTATION.len())
            .map_err(|_| AppError::limit("rotation slot count exceeds u8"))?,
        unique_slot(IndexOracle::ClaimGraph)?,
        unique_slot(IndexOracle::GraphAnalytics)?,
    )?)
}

pub(crate) fn specs() -> Result<&'static [IndexLifecycleSpec]> {
    validate_registry()?;
    Ok(&ROTATION)
}

pub(crate) fn provider_config(
    spec: &IndexLifecycleSpec,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    context: IndexConfigContext<'_>,
) -> Result<Value> {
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
        IndexConfigProfile::PagedVector => paged_vector_config(plan, workload),
        IndexConfigProfile::ClaimGraph => claim_graph_config(plan, workload),
        IndexConfigProfile::PagedGraphAnalytics => {
            paged_graph_analytics_config(plan, workload, context)
        }
        IndexConfigProfile::ScalarV1 => Ok(json!({})),
        IndexConfigProfile::LearnedSparseRuntime => {
            let document = context.learned_sparse.ok_or_else(|| {
                AppError::invalid(
                    "learned-sparse lifecycle slot requires a verified runtime-bound provider config",
                )
            })?;
            Ok(serde_json::from_slice(&document.runtime().provider_config)?)
        }
    }
}

fn paged_graph_analytics_config(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    context: IndexConfigContext<'_>,
) -> Result<Value> {
    const MEBIBYTE: u64 = 1024 * 1024;
    let source_generation = context
        .claim_graph_generation
        .filter(|value| *value != 0)
        .ok_or_else(|| {
            AppError::invalid("graph analytics lifecycle requires an active Claim graph generation")
        })?;
    if !(1_000..=86_400_000).contains(&workload.window_deadline_ms) {
        return Err(AppError::invalid(
            "graph analytics lifecycle requires a 1 second..24 hour window deadline",
        ));
    }
    let max_edges = plan
        .limits
        .max_events
        .checked_mul(u64::from(workload.ingests_per_window))
        .ok_or_else(|| AppError::limit("planned graph analytics edge capacity overflows"))?;
    let max_vertices = max_edges
        .checked_mul(2)
        .ok_or_else(|| AppError::limit("planned graph analytics vertex capacity overflows"))?;
    let max_result_rows = max_vertices
        .checked_mul(2)
        .ok_or_else(|| AppError::limit("planned graph analytics result capacity overflows"))?;
    if max_edges == 0 || max_vertices == 0 || max_result_rows == 0 {
        return Err(AppError::invalid(
            "planned graph analytics capacities must be nonzero",
        ));
    }
    u32::try_from(max_vertices).map_err(|_| {
        AppError::limit("planned graph analytics vertices exceed the u32 physical ordinal")
    })?;

    Ok(json!({
        "analytics": {
            "source_generation": source_generation,
            "valid_at": 1,
            "relationship_types": ["records"],
            "max_vertices": max_vertices,
            "max_edges": max_edges,
            "max_result_rows": max_result_rows,
            "max_jobs": 2,
            "max_query_rows": workload.max_results_per_operation,
            "max_build_millis": workload.window_deadline_ms,
            "page_bytes": 64 * 1024,
            "codec": "lz4",
            "jobs": [
                {
                    "algorithm": "page_rank",
                    "job_id": "pagerank",
                    "config": {
                        "damping": 0.85,
                        "tolerance": 1.0e-10,
                        "max_iterations": 256
                    }
                },
                {
                    "algorithm": "weakly_connected_components",
                    "job_id": "wcc"
                }
            ]
        },
        "external": {
            "run_memory_bytes": 32 * MEBIBYTE,
            "fan_in": 16,
            "maximum_runs": 4_096,
            "maximum_merge_passes": 32,
            "maximum_scratch_bytes": 4_u64 * 1024 * 1024 * MEBIBYTE,
            "maximum_final_bytes": 2_u64 * 1024 * 1024 * MEBIBYTE
        },
        "layout": {
            "extent_bytes": 256 * 1024,
            "maximum_extent_bytes": 4 * MEBIBYTE,
            "maximum_root_bytes": 8 * MEBIBYTE
        }
    }))
}

fn claim_graph_config(plan: &SoakPlan, workload: &WorkloadPlan) -> Result<Value> {
    let max_edges = plan
        .limits
        .max_events
        .checked_mul(u64::from(workload.ingests_per_window))
        .ok_or_else(|| AppError::limit("planned Claim graph edge capacity overflows"))?;
    let max_vertices = max_edges
        .checked_mul(2)
        .ok_or_else(|| AppError::limit("planned Claim graph vertex capacity overflows"))?;
    let max_adjacency_entries = max_edges
        .checked_mul(2)
        .ok_or_else(|| AppError::limit("planned Claim graph adjacency capacity overflows"))?;
    let max_overlay_edges = u64::from(workload.ingests_per_window)
        .checked_mul(u64::from(workload.index_every_windows))
        .and_then(|value| value.checked_mul(ROTATION.len() as u64))
        .ok_or_else(|| AppError::limit("planned Claim graph overlay capacity overflows"))?;
    if max_edges == 0 || max_overlay_edges == 0 {
        return Err(AppError::invalid(
            "planned Claim graph and overlay capacities must be nonzero",
        ));
    }
    for (name, capacity) in [
        ("edge", max_edges),
        ("vertex", max_vertices),
        ("adjacency", max_adjacency_entries),
    ] {
        u32::try_from(capacity).map_err(|_| {
            AppError::limit(format!(
                "planned Claim graph {name} capacity exceeds its u32 physical format"
            ))
        })?;
    }
    Ok(json!({
        "max_edges": max_edges,
        "max_vertices": max_vertices,
        "max_adjacency_entries": max_adjacency_entries,
        "max_overlay_edges": max_overlay_edges,
        "max_query_seeds": workload.max_results_per_operation,
        "max_query_hops": 2,
        "max_relationship_type_bytes": 64
    }))
}

fn paged_vector_config(plan: &SoakPlan, workload: &WorkloadPlan) -> Result<Value> {
    const MEBIBYTE: u64 = 1024 * 1024;
    const RERANK_FACTOR: u32 = 8;
    let max_documents = plan
        .limits
        .max_events
        .checked_mul(u64::from(workload.ingests_per_window))
        .ok_or_else(|| AppError::limit("planned Claim vector capacity overflows"))?;
    let max_overlay_documents = u64::from(workload.ingests_per_window)
        .checked_mul(u64::from(workload.index_every_windows))
        .and_then(|value| value.checked_mul(ROTATION.len() as u64))
        .ok_or_else(|| AppError::limit("planned Claim vector overlay capacity overflows"))?;
    if max_documents == 0 || max_overlay_documents == 0 {
        return Err(AppError::invalid(
            "planned Claim vector and overlay capacities must be nonzero",
        ));
    }
    let partition_count = u32::try_from(max_documents.min(256))
        .map_err(|_| AppError::limit("planned vector partition count exceeds u32"))?;
    let max_query_k = workload.max_results_per_operation;
    let max_rerank_candidates = max_query_k
        .checked_mul(RERANK_FACTOR)
        .ok_or_else(|| AppError::limit("planned vector rerank capacity overflows"))?;
    let dimension = u64::from(workload.embedding_dimensions);
    let candidate_model_file_bytes = dimension
        .checked_mul(32)
        .and_then(|bytes| bytes.checked_add(MEBIBYTE))
        .ok_or_else(|| AppError::limit("planned vector candidate model capacity overflows"))?;
    let candidate_model_resident_bytes = candidate_model_file_bytes
        .checked_mul(2)
        .ok_or_else(|| AppError::limit("planned vector candidate resident capacity overflows"))?;
    let partition_model_file_bytes = dimension
        .checked_mul(u64::from(partition_count))
        .and_then(|elements| elements.checked_mul(4))
        .and_then(|bytes| bytes.checked_add(MEBIBYTE))
        .ok_or_else(|| AppError::limit("planned vector partition model capacity overflows"))?;
    let partition_model_resident_bytes = partition_model_file_bytes
        .checked_mul(2)
        .ok_or_else(|| AppError::limit("planned vector partition resident capacity overflows"))?;

    Ok(json!({
        "dimension": workload.embedding_dimensions,
        "metric": "cosine",
        "curvature": 1.0,
        "normalization": "none",
        "data_page_bytes": 32 * 1024,
        "directory_leaf_bytes": 16 * 1024,
        "compression": "adaptive_lz4_fast",
        "max_page_expansion_ratio": 128,
        "max_documents": max_documents,
        "max_tenants": workload.tenant_count,
        "max_pages": max_documents,
        "max_overlay_documents": max_overlay_documents,
        "max_query_k": max_query_k,
        "max_rerank_candidates": max_rerank_candidates,
        "candidate_quantization": {
            "provider_id": "builtin.vector.segmented-rabitq4",
            "build_seed": 7,
            "rerank_factor": RERANK_FACTOR,
            "exact_scan_threshold": 1,
            "rerank_max_gap_bytes": 0,
            "maximum_model_file_bytes": candidate_model_file_bytes,
            "maximum_model_resident_bytes": candidate_model_resident_bytes
        },
        "partitioning": {
            "provider_id": "builtin.vector.partition.centroid",
            "build_seed": 7,
            "partition_count": partition_count,
            "max_training_vectors": max_documents.min(100_000),
            "training_iterations": 12,
            "nprobe": partition_count.min(8),
            "max_partitions_per_tenant": partition_count,
            "maximum_partition_skew_permille": 8_000,
            "point_route_node_bytes": 64 * 1024,
            "partition_directory_node_bytes": 64 * 1024,
            "maximum_model_file_bytes": partition_model_file_bytes,
            "maximum_model_resident_bytes": partition_model_resident_bytes
        }
    }))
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
    use cognivium_index_api::IndexProvider;
    use cognivium_index_graph_analytics::PagedGraphAnalyticsIndexProvider;

    use super::*;
    use crate::cli::{Cli, Command};
    use crate::profile;

    fn plan_and_workload() -> (SoakPlan, WorkloadPlan) {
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
        let workload = profile::build_workload(&args).unwrap();
        let plan = profile::build_plan(&args, &workload, [1; 32], [2; 16]).unwrap();
        (plan, workload)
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
    fn maintenance_layout_uses_typed_registry_dependencies_without_changing_rotation() {
        use cognivium_soak_certification::AnalyticsMaintenance;

        let layout = rotation_layout().unwrap();
        let first = layout.schedule(3, 4, 4).unwrap();
        assert_eq!(
            ROTATION[usize::from(first.bootstrap_slot().unwrap())].oracle,
            IndexOracle::ClaimGraph
        );
        let AnalyticsMaintenance::Separate { slot } = first.analytics() else {
            panic!("first refresh must have its own lifecycle");
        };
        assert_eq!(
            ROTATION[usize::from(slot)].oracle,
            IndexOracle::GraphAnalytics
        );
        let shared = layout.schedule(15, 4, 4).unwrap();
        assert_eq!(
            shared.analytics(),
            AnalyticsMaintenance::ReuseRotation { slot }
        );
        assert_eq!(shared.commit_count(), 3);
        for period in [1, 4, 7, u32::MAX] {
            for cycle in 0..3_u64 {
                for (index, expected) in ROTATION.iter().enumerate() {
                    let ordinal =
                        (cycle * ROTATION.len() as u64 + index as u64 + 1) * u64::from(period);
                    assert_eq!(select(ordinal - 1, period).unwrap(), expected);
                }
            }
        }
    }

    #[test]
    fn configs_are_workload_bound_and_sparse_fails_closed() {
        let (plan, workload) = plan_and_workload();
        let empty = IndexConfigContext::default();
        let fulltext = provider_config(&ROTATION[0], &plan, &workload, empty).unwrap();
        assert_eq!(fulltext["max_documents"], workload.max_query_scan_rows);
        let vector = provider_config(&ROTATION[1], &plan, &workload, empty).unwrap();
        assert_eq!(vector["dimension"], workload.embedding_dimensions);
        assert_eq!(
            vector["max_documents"],
            plan.limits.max_events * u64::from(workload.ingests_per_window)
        );
        assert_eq!(vector["max_tenants"], workload.tenant_count);
        assert_eq!(vector["max_overlay_documents"], 128);
        assert_eq!(vector["max_query_k"], workload.max_results_per_operation);
        assert_eq!(vector["max_rerank_candidates"], 800);
        assert_eq!(
            vector["candidate_quantization"]["provider_id"],
            "builtin.vector.segmented-rabitq4"
        );
        assert_eq!(vector["candidate_quantization"]["exact_scan_threshold"], 1);
        assert_eq!(vector["partitioning"]["partition_count"], 64);
        assert_eq!(vector["partitioning"]["nprobe"], 8);
        let graph = provider_config(&ROTATION[2], &plan, &workload, empty).unwrap();
        assert_eq!(graph["max_edges"], 64);
        assert_eq!(graph["max_vertices"], 128);
        assert_eq!(graph["max_adjacency_entries"], 128);
        assert_eq!(graph["max_overlay_edges"], 128);
        assert_eq!(graph["max_query_seeds"], 100);
        assert_eq!(graph["max_query_hops"], 2);
        assert_eq!(graph["max_relationship_type_bytes"], 64);
        let analytics = provider_config(
            &ROTATION[3],
            &plan,
            &workload,
            IndexConfigContext {
                claim_graph_generation: Some(2),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(analytics["analytics"]["source_generation"], 2);
        assert_eq!(analytics["analytics"]["max_edges"], 64);
        assert_eq!(analytics["analytics"]["max_vertices"], 128);
        assert_eq!(analytics["analytics"]["max_result_rows"], 256);
        assert_eq!(analytics["analytics"]["max_jobs"], 2);
        assert_eq!(analytics["analytics"]["max_query_rows"], 100);
        assert_eq!(analytics["analytics"]["max_build_millis"], 300_000);
        assert_eq!(analytics["analytics"]["jobs"][0]["job_id"], "pagerank");
        assert_eq!(analytics["analytics"]["jobs"][1]["job_id"], "wcc");
        let analytics_bytes = serde_json::to_vec(&analytics).unwrap();
        assert!(
            PagedGraphAnalyticsIndexProvider::default()
                .validate(&analytics_bytes)
                .is_ok()
        );
        let resource = provider_config(&ROTATION[4], &plan, &workload, empty).unwrap();
        assert_eq!(ROTATION[4].config, IndexConfigProfile::ScalarV1);
        assert_eq!(ROTATION[6].config, IndexConfigProfile::ScalarV1);
        assert_eq!(
            provider_config(&ROTATION[6], &plan, &workload, empty).unwrap(),
            json!({})
        );
        assert_eq!(ROTATION[6].index_id, "memory-temporal");
        assert_eq!(ROTATION[6].provider, ROTATION[4].provider);
        assert!(!ROTATION[6].persistent_artifact);
        assert_eq!(ROTATION[4].provider, "builtin.scalar");
        assert_eq!(resource, json!({}));
        assert!(provider_config(&ROTATION[3], &plan, &workload, empty).is_err());
        assert!(provider_config(&ROTATION[7], &plan, &workload, empty).is_err());

        let mut excessive_plan = plan;
        excessive_plan.limits.max_events = u64::from(u32::MAX);
        assert!(provider_config(&ROTATION[2], &excessive_plan, &workload, empty).is_err());
        assert!(
            provider_config(
                &ROTATION[3],
                &excessive_plan,
                &workload,
                IndexConfigContext {
                    claim_graph_generation: Some(2),
                    ..Default::default()
                },
            )
            .is_err()
        );
    }

    #[test]
    fn sparse_provider_configuration_is_exactly_the_validated_runtime_snapshot() {
        let (plan, workload) = plan_and_workload();
        let document = LearnedSparseConfigDocument::parse(
            include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/examples/config/learned-sparse.json"
            )),
            &Default::default(),
        )
        .unwrap();
        let context = IndexConfigContext {
            learned_sparse: Some(&document),
            ..Default::default()
        };
        let actual = provider_config(&ROTATION[7], &plan, &workload, context).unwrap();
        let expected: Value = serde_json::from_slice(&document.runtime().provider_config).unwrap();
        assert_eq!(actual, expected);
        assert!(actual["model"]["pipeline_digest"].is_object());
        // The registry must not silently raise operator limits to fit this plan.
        let mut larger_plan = plan;
        larger_plan.limits.max_events *= 2;
        assert_eq!(
            provider_config(&ROTATION[7], &larger_plan, &workload, context).unwrap(),
            expected
        );
    }
}
