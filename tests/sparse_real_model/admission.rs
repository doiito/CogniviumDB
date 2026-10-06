use std::fs;

use cognivium_common::SharedMemoryBudget;
use cognivium_learned_sparse_fastembed::{FastEmbedSpladeConfig, FastEmbedSpladeProducer};
use cognivium_learned_sparse_model::{MANIFEST_FILE, ModelBundleLimits, open_verified_bundle};

use super::assets::{Fixture, budget};

pub fn reject_wrong_contracts(fixture: &Fixture) {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024 * 1024);
    for wrong_output in [true, false] {
        let mut manifest = fixture.manifest.clone();
        if wrong_output {
            manifest.onnx.output = "last_hidden_state".into();
        } else {
            manifest.onnx.minimum_opset = 14;
            manifest.onnx.maximum_opset = 18;
        }
        let manifest = manifest
            .with_pipeline_digest(ModelBundleLimits::default())
            .unwrap();
        assert_ne!(
            manifest.identity.pipeline_digest,
            fixture.manifest.identity.pipeline_digest
        );
        fs::write(
            fixture.bundle_root.join(MANIFEST_FILE),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let bundle = open_verified_bundle(
            &fixture.bundle_root,
            ModelBundleLimits::default(),
            &mut budget(),
        )
        .unwrap();
        let error = FastEmbedSpladeProducer::from_verified_bundle(
            &bundle,
            FastEmbedSpladeConfig::default(),
            &memory,
            &mut budget(),
        )
        .unwrap_err();
        assert_eq!(
            error.message,
            if wrong_output {
                "SPLADE declared output is missing"
            } else {
                "SPLADE model opset does not match its contract"
            }
        );
        assert_eq!(
            memory.usage().used,
            0,
            "failed session construction must release its parent reservation"
        );
    }
    fs::write(
        fixture.bundle_root.join(MANIFEST_FILE),
        serde_json::to_vec(&fixture.manifest).unwrap(),
    )
    .unwrap();
}
