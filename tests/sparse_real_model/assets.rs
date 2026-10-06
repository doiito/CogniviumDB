//! Opt-in test preparation. No production path calls this module.
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::FormatVersion;
use cognivium_index_api::sparse::{
    SparseEmbeddingLimits, SparseModelIdentity, SparseOutputTransform,
};
use cognivium_learned_sparse_model::{
    MANIFEST_FILE, MODEL_BUNDLE_SCHEMA_VERSION, ModelBundleFile, ModelBundleLimits, ModelFileRole,
    OnnxSparseContract, SparseModelBundleManifest,
};

pub struct Fixture {
    pub directory: tempfile::TempDir,
    pub bundle_root: PathBuf,
    pub manifest: SparseModelBundleManifest,
    pub native_library: PathBuf,
    pub native_digest: Digest,
}

pub fn budget() -> ResourceBudget {
    ResourceBudget::new(
        1_000_000,
        16 * 1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(300)),
    )
}

pub fn digest_reader(mut reader: impl Read) -> Digest {
    let mut hash = blake3::Hasher::new();
    let mut block = [0_u8; 128 * 1024];
    loop {
        let count = reader.read(&mut block).unwrap();
        if count == 0 {
            break;
        }
        hash.update(&block[..count]);
    }
    Digest::from_blake3_bytes(*hash.finalize().as_bytes())
}

fn output(command: &mut Command) -> String {
    let result = command
        .output()
        .expect("required asset-verification tool unavailable");
    assert!(
        result.status.success(),
        "asset-verification tool failed: {:?}",
        result.status
    );
    String::from_utf8(result.stdout).unwrap().trim().to_owned()
}

fn regular(path: &Path, maximum: u64) -> u64 {
    let metadata = fs::symlink_metadata(path).expect("required offline asset is missing");
    assert!(metadata.is_file() && metadata.len() > 0 && metadata.len() <= maximum);
    metadata.len()
}

impl Fixture {
    pub fn prepare() -> Self {
        let assets =
            PathBuf::from(std::env::var_os("COGNIVIUM_SPARSE_TEST_ASSETS").expect(
                "explicit COGNIVIUM_SPARSE_TEST_ASSETS is required; test does not download",
            ));
        let test_root = PathBuf::from(
            std::env::var_os("COGNIVIUM_SPARSE_TEST_ROOT")
                .expect("explicit persistent COGNIVIUM_SPARSE_TEST_ROOT is required"),
        );
        for root in [&assets, &test_root] {
            assert!(root.is_absolute() && root.is_dir());
            assert_ne!(
                output(Command::new("stat").args(["-f", "-c", "%T"]).arg(root)),
                "tmpfs"
            );
            assert_eq!(
                &fs::canonicalize(root).unwrap(),
                root,
                "test roots must not use symlink aliases"
            );
        }
        let arch = std::env::consts::ARCH;
        assert!(matches!(arch, "x86_64" | "aarch64"));
        assert_eq!(
            output(Command::new("uname").arg("-m")),
            arch,
            "native execution is required"
        );
        let lock: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/sparse-model-assets.json")).unwrap();
        assert_eq!(lock["schema_version"], 1);
        let directory = tempfile::tempdir_in(test_root).unwrap();
        let bundle_root = directory.path().join("bundle");
        fs::create_dir(&bundle_root).unwrap();
        let roles = [
            ("model.onnx", ModelFileRole::Model),
            ("tokenizer.json", ModelFileRole::Tokenizer),
            ("vocab.txt", ModelFileRole::Vocabulary),
            ("config.json", ModelFileRole::ModelConfig),
            ("tokenizer_config.json", ModelFileRole::TokenizerConfig),
            ("special_tokens_map.json", ModelFileRole::SpecialTokens),
        ];
        let mut files = Vec::new();
        for (name, role) in roles {
            let pin = lock["model"]["files"]
                .as_array()
                .unwrap()
                .iter()
                .find(|pin| pin["name"] == name)
                .unwrap();
            let source = assets.join("model").join(name);
            let bytes = regular(&source, 1024 * 1024 * 1024);
            assert_eq!(bytes, pin["bytes"].as_u64().unwrap());
            // Verify the private copy that will actually be admitted, not an earlier source read.
            let destination = bundle_root.join(name);
            assert_eq!(fs::copy(&source, &destination).unwrap(), bytes);
            let actual = match pin["algorithm"].as_str().unwrap() {
                "sha256" => output(Command::new("sha256sum").arg(&destination))
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .to_owned(),
                "git-blob-sha1" => output(
                    Command::new("git")
                        .args(["hash-object", "--no-filters"])
                        .arg(&destination),
                ),
                algorithm => panic!("unsupported asset pin: {algorithm}"),
            };
            assert_eq!(
                actual,
                pin["digest"].as_str().unwrap(),
                "untrusted model asset: {name}"
            );
            let digest = digest_reader(File::open(destination).unwrap());
            files.push(ModelBundleFile {
                role,
                name: name.into(),
                bytes,
                digest,
            });
        }
        let member_digest = |role| {
            files
                .iter()
                .find(|file| file.role == role)
                .unwrap()
                .digest
                .clone()
        };
        let manifest = SparseModelBundleManifest {
            schema_version: MODEL_BUNDLE_SCHEMA_VERSION,
            identity: SparseModelIdentity {
                provider_id: cognivium_types::ProviderId::parse("builtin.sparse.splade").unwrap(),
                format: FormatVersion { major: 1, minor: 0 },
                revision: lock["model"]["revision"].as_str().unwrap().into(),
                model_digest: member_digest(ModelFileRole::Model),
                tokenizer_digest: member_digest(ModelFileRole::Tokenizer),
                vocabulary_digest: member_digest(ModelFileRole::Vocabulary),
                pipeline_digest: Digest::blake3(&[]),
                vocabulary_size: 30_522,
                output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
            },
            inference_limits: SparseEmbeddingLimits {
                maximum_input_bytes: 4096,
                maximum_tokens: 128,
                maximum_batch_size: 8,
                maximum_non_zero: 2048,
            },
            onnx: OnnxSparseContract {
                input_ids: "input_ids".into(),
                attention_mask: "attention_mask".into(),
                token_type_ids: Some("token_type_ids".into()),
                output: "logits".into(),
                output_rank: 3,
                minimum_opset: 11,
                maximum_opset: 11,
            },
            files,
        }
        .with_pipeline_digest(ModelBundleLimits::default())
        .unwrap();
        let mut file = File::create_new(bundle_root.join(MANIFEST_FILE)).unwrap();
        file.write_all(&serde_json::to_vec(&manifest).unwrap())
            .unwrap();
        file.sync_all().unwrap();
        File::open(&bundle_root).unwrap().sync_all().unwrap();

        let runtime = &lock["runtime"]["assets"][arch];
        let archive_name = runtime["name"].as_str().unwrap();
        let archive = assets.join(archive_name);
        assert_eq!(
            regular(&archive, 64 * 1024 * 1024),
            runtime["bytes"].as_u64().unwrap()
        );
        assert_eq!(
            output(Command::new("sha256sum").arg(&archive))
                .split_whitespace()
                .next()
                .unwrap(),
            runtime["sha256"].as_str().unwrap()
        );
        let member = format!(
            "{}/lib/libonnxruntime.so.1.30.0",
            archive_name.strip_suffix(".tgz").unwrap()
        );
        let native_library = assets.join(&member);
        regular(&native_library, 512 * 1024 * 1024);
        let native_digest = digest_reader(File::open(&native_library).unwrap());
        let mut unpack = Command::new("tar")
            .args(["-xOz", "-f"])
            .arg(archive)
            .arg(member)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        assert_eq!(
            native_digest,
            digest_reader(unpack.stdout.take().unwrap()),
            "native member differs from pinned archive"
        );
        assert!(unpack.wait().unwrap().success());
        eprintln!(
            "real-model pipeline={} native={} arch={arch}",
            manifest.identity.pipeline_digest.value, native_digest.value
        );
        Self {
            directory,
            bundle_root,
            manifest,
            native_library,
            native_digest,
        }
    }
}
