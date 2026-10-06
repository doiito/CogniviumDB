//! No model or database I/O: admit exactly one experimental configuration change.
use cognivium_common::{Result, StableError};
use cognivium_learned_sparse_cache::DocumentReuseConfig;
use cogniviumdb::config::LearnedSparseConfigDocument;
use cogniviumdb::engine::LearnedSparseRuntimeConfig;

use crate::paired_samples::Arm;

pub const REUSE: DocumentReuseConfig = DocumentReuseConfig {
    maximum_entries: 4_096,
    memory_hard_bytes: 64 * 1024 * 1024,
};

#[derive(Debug)]
pub struct SparsePairConfig {
    documents: [LearnedSparseConfigDocument; 2],
}

impl SparsePairConfig {
    pub fn from_disabled(runtime: LearnedSparseRuntimeConfig) -> Result<Self> {
        if runtime.document_reuse != DocumentReuseConfig::default() {
            return Err(invalid("baseline must explicitly disable document reuse"));
        }
        let mut enabled = runtime.clone();
        enabled.document_reuse = REUSE;
        Self::new(
            LearnedSparseConfigDocument::new(runtime, &Default::default())?,
            LearnedSparseConfigDocument::new(enabled, &Default::default())?,
        )
    }

    pub fn new(
        disabled: LearnedSparseConfigDocument,
        enabled: LearnedSparseConfigDocument,
    ) -> Result<Self> {
        let resources = cognivium_resource_governor::ResourceGovernorConfig::default();
        if resources.retained_memory_hard_bytes != 4 * 1024 * 1024 * 1024 {
            return Err(invalid(
                "fixed pair requires the original 4 GiB parent policy",
            ));
        }
        // A caller may have admitted a document under a larger parent elsewhere.
        // Re-admit both under this experiment's actual, unchanged parent policy.
        let disabled = LearnedSparseConfigDocument::new(disabled.runtime().clone(), &resources)?;
        let enabled = LearnedSparseConfigDocument::new(enabled.runtime().clone(), &resources)?;
        if disabled.runtime().document_reuse != DocumentReuseConfig::default()
            || enabled.runtime().document_reuse != REUSE
            || disabled.runtime().generation_timeout_millis != 60_000
        {
            return Err(invalid("pair policy differs from fixed acceptance limits"));
        }
        let mut normalized = enabled.runtime().clone();
        normalized.document_reuse = disabled.runtime().document_reuse;
        if &normalized != disabled.runtime() || disabled.digest() == enabled.digest() {
            return Err(invalid("pair differs beyond the document reuse policy"));
        }
        Ok(Self {
            documents: [disabled, enabled],
        })
    }

    pub fn document(&self, arm: Arm) -> &LearnedSparseConfigDocument {
        &self.documents[arm.index()]
    }

    pub fn digests(&self) -> [[u8; 32]; 2] {
        [self.documents[0].digest(), self.documents[1].digest()]
    }
}

fn invalid(message: &'static str) -> StableError {
    StableError::new("SPARSE_PAIR_CONFIG", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn baseline() -> LearnedSparseRuntimeConfig {
        LearnedSparseConfigDocument::parse(
            include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/examples/config/learned-sparse.json"
            )),
            &Default::default(),
        )
        .unwrap()
        .runtime()
        .clone()
    }

    #[test]
    fn pair_freezes_same_bundle_and_distinct_complete_digests() {
        let baseline = baseline();
        let pair = SparsePairConfig::from_disabled(baseline.clone()).unwrap();
        let disabled = pair.document(Arm::Disabled);
        let enabled = pair.document(Arm::Reuse);
        assert_eq!(disabled.runtime(), &baseline);
        assert_eq!(
            disabled.runtime().bundle_root,
            enabled.runtime().bundle_root
        );
        assert_eq!(
            disabled.runtime().onnx_runtime.library_path,
            enabled.runtime().onnx_runtime.library_path
        );
        assert_eq!(
            disabled.runtime().onnx_runtime.library_digest,
            enabled.runtime().onnx_runtime.library_digest
        );
        assert_ne!(pair.digests()[0], pair.digests()[1]);
        assert_eq!(enabled.runtime().document_reuse, REUSE);
        let mut changed = baseline;
        changed.document_reuse = REUSE;
        assert!(SparsePairConfig::from_disabled(changed).is_err());
    }

    #[test]
    fn additional_valid_path_thread_budget_or_provider_drift_is_rejected() {
        let pair = SparsePairConfig::from_disabled(baseline()).unwrap();
        let mutations: [fn(&mut LearnedSparseRuntimeConfig); 7] = [
            |config| config.bundle_root.push("different"),
            |config| config.onnx_runtime.library_path.push("different"),
            |config| config.adapter.intra_threads += 1,
            |config| config.generation_timeout_millis -= 1,
            |config| config.maximum_query_io_bytes += 1,
            |config| config.document_reuse.maximum_entries -= 1,
            |config| {
                let mut provider: cognivium_index_sparse_paged::PagedSparseConfig =
                    serde_json::from_slice(&config.provider_config).unwrap();
                provider.model.revision.push_str("-different");
                config.provider_config = serde_json::to_vec(&provider).unwrap();
            },
        ];
        for mutate in mutations {
            let mut changed = pair.document(Arm::Reuse).runtime().clone();
            mutate(&mut changed);
            let changed = LearnedSparseConfigDocument::new(changed, &Default::default()).unwrap();
            assert!(SparsePairConfig::new(pair.document(Arm::Disabled).clone(), changed).is_err());
        }
    }

    #[test]
    fn larger_external_parent_admission_does_not_relax_the_fixed_pair() {
        let mut baseline = baseline();
        baseline.inference_memory_hard_bytes = 5 * 1024 * 1024 * 1024;
        let resources = cognivium_resource_governor::ResourceGovernorConfig {
            retained_memory_hard_bytes: 8 * 1024 * 1024 * 1024,
            ..Default::default()
        };
        let disabled = LearnedSparseConfigDocument::new(baseline.clone(), &resources).unwrap();
        baseline.document_reuse = REUSE;
        let enabled = LearnedSparseConfigDocument::new(baseline, &resources).unwrap();
        assert!(SparsePairConfig::new(disabled, enabled).is_err());
    }
}
