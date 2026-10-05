use std::fs;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_types::ProviderId;

use super::*;
use crate::{MANIFEST_FILE, MODEL_BUNDLE_SCHEMA_VERSION, open_verified_bundle};

fn fixture() -> SparseModelBundleManifest {
    let root = tempfile::tempdir().unwrap();
    crate::tests::fixture(root.path())
}

fn assert_rebinds(manifest: &SparseModelBundleManifest, changed: SparseModelBundleManifest) {
    assert_eq!(
        changed.identity.pipeline_digest,
        manifest.identity.pipeline_digest
    );
    assert_eq!(
        changed
            .validate(ModelBundleLimits::default())
            .unwrap_err()
            .code,
        "SPARSE_MODEL_BUNDLE"
    );
    let rebound = changed
        .with_pipeline_digest(ModelBundleLimits::default())
        .unwrap();
    rebound.validate(ModelBundleLimits::default()).unwrap();
    assert_ne!(rebound.identity, manifest.identity);
    assert_ne!(
        rebound.identity.pipeline_digest,
        manifest.identity.pipeline_digest
    );
}

#[test]
fn all_semantic_fields_and_file_roles_are_bound() {
    let manifest = fixture();
    let mutations: &[fn(&mut SparseModelBundleManifest)] = &[
        |m| m.identity.provider_id = ProviderId::parse("builtin.sparse.other").unwrap(),
        |m| m.identity.format.major += 1,
        |m| m.identity.format.minor += 1,
        |m| m.identity.revision.push('x'),
        |m| m.identity.vocabulary_size += 1,
        |m| m.inference_limits.maximum_input_bytes -= 1,
        |m| m.inference_limits.maximum_tokens -= 1,
        |m| m.inference_limits.maximum_batch_size -= 1,
        |m| m.inference_limits.maximum_non_zero -= 1,
        |m| m.onnx.input_ids.push('x'),
        |m| m.onnx.attention_mask.push('x'),
        |m| m.onnx.token_type_ids.as_mut().unwrap().push('x'),
        |m| m.onnx.token_type_ids = None,
        |m| m.onnx.output.push('x'),
        |m| m.onnx.minimum_opset += 1,
        |m| m.onnx.maximum_opset += 1,
    ];
    for mutate in mutations {
        let mut changed = manifest.clone();
        mutate(&mut changed);
        assert_rebinds(&manifest, changed);
    }
    for index in 0..6 {
        let mut changed = manifest.clone();
        changed.files[index].bytes += 1;
        assert_rebinds(&manifest, changed);
        let mut changed = manifest.clone();
        let digest = Digest::blake3(b"changed file");
        match changed.files[index].role {
            ModelFileRole::Model => changed.identity.model_digest = digest.clone(),
            ModelFileRole::Tokenizer => changed.identity.tokenizer_digest = digest.clone(),
            ModelFileRole::Vocabulary => changed.identity.vocabulary_digest = digest.clone(),
            _ => {}
        }
        changed.files[index].digest = digest;
        assert_rebinds(&manifest, changed);
    }
}

#[test]
fn packaging_order_names_and_json_whitespace_do_not_change_identity() {
    let manifest = fixture();
    for offset in 0..manifest.files.len() {
        let mut changed = manifest.clone();
        changed.files.rotate_left(offset);
        changed.files.reverse();
        for (ordinal, file) in changed.files.iter_mut().enumerate() {
            file.name = format!("member-{ordinal}");
        }
        changed.validate(ModelBundleLimits::default()).unwrap();
        let json = serde_json::to_vec_pretty(&changed).unwrap();
        let decoded: SparseModelBundleManifest = serde_json::from_slice(&json).unwrap();
        decoded.validate(ModelBundleLimits::default()).unwrap();
        assert_eq!(
            decoded
                .computed_pipeline_digest(ModelBundleLimits::default())
                .unwrap(),
            manifest.identity.pipeline_digest
        );
    }
}

#[test]
fn generic_three_role_bundle_remains_valid_but_has_a_distinct_pipeline() {
    let manifest = fixture();
    let mut reduced = manifest.clone();
    reduced.files.truncate(3);
    assert_rebinds(&manifest, reduced.clone());
    reduced
        .with_pipeline_digest(ModelBundleLimits::default())
        .unwrap()
        .validate(ModelBundleLimits::default())
        .unwrap();
}

#[test]
fn legacy_missing_noncanonical_and_invalid_shapes_are_rejected() {
    let manifest = fixture();
    let mutations: &[fn(&mut SparseModelBundleManifest)] = &[
        |m| m.schema_version = 1,
        |m| m.schema_version = MODEL_BUNDLE_SCHEMA_VERSION + 1,
        |m| m.identity.pipeline_digest.value = "00".into(),
        |m| m.identity.pipeline_digest.value = "A".repeat(64),
        |m| m.identity.pipeline_digest.algorithm = "sha256".into(),
        |m| m.files.push(m.files[0].clone()),
        |m| {
            m.files.remove(0);
        },
        |m| m.files[3].name = "../config.json".into(),
        |m| m.onnx.output_rank = 4,
        |m| m.onnx.minimum_opset = m.onnx.maximum_opset + 1,
        |m| m.onnx.input_ids.clear(),
        |m| m.identity.pipeline_digest = Digest::blake3(b"forged"),
    ];
    for mutate in mutations {
        let mut changed = manifest.clone();
        mutate(&mut changed);
        assert!(changed.validate(ModelBundleLimits::default()).is_err());
    }
    let mut missing = serde_json::to_value(&manifest).unwrap();
    missing["identity"]
        .as_object_mut()
        .unwrap()
        .remove("pipeline_digest");
    assert!(serde_json::from_value::<SparseModelBundleManifest>(missing).is_err());
}

#[test]
fn wrong_pipeline_is_rejected_before_any_member_file_io() {
    let root = tempfile::tempdir().unwrap();
    let mut manifest = crate::tests::fixture(root.path());
    manifest.inference_limits.maximum_tokens -= 1;
    let bytes = serde_json::to_vec(&manifest).unwrap();
    fs::write(root.path().join(MANIFEST_FILE), &bytes).unwrap();
    // Only the manifest fits the budget. Reading even one model byte would
    // change the error to BUDGET_EXCEEDED. A removed member would give IO.
    fs::remove_file(root.path().join("model.onnx")).unwrap();
    let mut budget = ResourceBudget::new(
        1,
        bytes.len() as u64,
        Deadline::after(Duration::from_secs(5)),
    );
    let error =
        open_verified_bundle(root.path(), ModelBundleLimits::default(), &mut budget).unwrap_err();
    assert_eq!(error.code, "SPARSE_MODEL_BUNDLE");
    assert_eq!(budget.remaining_io_bytes(), 0);
}

#[test]
fn canonical_bytes_match_independent_literal_wire_oracle() {
    let manifest = fixture();
    let mut wire = b"CogniviumDB.SparsePipeline.v1\0".to_vec();
    wire.extend_from_slice(b"\x15\0\0\0builtin.sparse.splade\x01\0\0\0\x07\0\0\0fixture");
    for bytes in [b"onnx".as_slice(), b"tokenizer", b"zero\none\n"] {
        wire.extend_from_slice(blake3::hash(bytes).to_hex().as_bytes());
    }
    wire.extend_from_slice(b"\x02\0\0\0\x01\0\x10\0\0\x80\0\0\0\x08\0\x02\0\0\0");
    wire.extend_from_slice(b"\x09\0\0\0input_ids\x0e\0\0\0attention_mask\x01\x0e\0\0\0token_type_ids\x06\0\0\0logits\x03\x0e\0\x12\0\x06\0");
    for (tag, bytes) in [
        (1, b"onnx".as_slice()),
        (2, b"tokenizer"),
        (3, b"zero\none\n"),
        (4, b"{}"),
        (5, b"{}"),
        (6, b"{}"),
    ] {
        wire.push(tag);
        wire.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        wire.extend_from_slice(blake3::hash(bytes).to_hex().as_bytes());
    }
    let oracle = Digest::blake3(&wire);
    assert_eq!(manifest.identity.pipeline_digest, oracle);
    assert_eq!(
        oracle.value,
        "4e3fed76f9ec9cf6f2feffb997fb916235cd4e3cd2b0c948271519817b8ac76b"
    );
}
