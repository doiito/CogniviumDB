use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use cognivium_index_vector_paged::PAGED_VECTOR_FORMAT;
use cognivium_soak_certification::{SoakPlan, WorkloadPlan};
use cogniviumdb::DatabaseConfig;
use cogniviumdb::config::LearnedSparseConfigDocument;

use crate::error::{AppError, Result};
use crate::paths::RuntimeRoots;

const CONFIG_DOMAIN: &[u8] = b"cognivium-soak-runtime-config-v2\0";
const DATABASE_IDENTITY_DOMAIN: &[u8] = b"cognivium-soak-database-identity-v1";
const FORMAT_SET_DOMAIN: &[u8] = b"cognivium-soak-expected-format-set-v2\0";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    database_root: PathBuf,
    backup_root: PathBuf,
    restore_root: PathBuf,
    max_text_bytes: u32,
    embedding_dimensions: u16,
    learned_sparse: Option<LearnedSparseConfigDocument>,
}

impl RuntimeConfig {
    pub fn new(
        roots: &RuntimeRoots,
        workload: &WorkloadPlan,
        learned_sparse: Option<LearnedSparseConfigDocument>,
    ) -> Result<Self> {
        let config = Self {
            database_root: roots.database.clone(),
            backup_root: roots.backups.clone(),
            restore_root: roots.restores.clone(),
            max_text_bytes: workload.max_text_bytes,
            embedding_dimensions: workload.embedding_dimensions,
            learned_sparse,
        };
        let _ = config.canonical_bytes()?;
        Ok(config)
    }

    pub fn validate_plan(&self, plan: &SoakPlan) -> Result<()> {
        let actual = self.digest()?;
        if actual != plan.database_config_digest {
            return Err(AppError::invalid(
                "runtime Database configuration does not match the immutable soak plan",
            ));
        }
        Ok(())
    }

    pub fn database_config(&self) -> Result<DatabaseConfig> {
        let mut config = DatabaseConfig::new(&self.database_root);
        config.max_text_bytes = usize::try_from(self.max_text_bytes)
            .map_err(|_| AppError::limit("maximum text bytes exceed this platform"))?;
        config.max_embedding_dimensions = usize::from(self.embedding_dimensions);
        config.learned_sparse = self
            .learned_sparse
            .as_ref()
            .map(|doc| doc.runtime().clone());
        Ok(config)
    }

    pub fn restored_database_config(&self, root: &Path) -> Result<DatabaseConfig> {
        let mut config = self.database_config()?;
        config.data_dir = root.to_path_buf();
        Ok(config)
    }

    pub fn digest(&self) -> Result<[u8; 32]> {
        Ok(*blake3::hash(&self.canonical_bytes()?).as_bytes())
    }

    pub fn database_identity(&self, run_id: [u8; 16]) -> Result<[u8; 32]> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(DATABASE_IDENTITY_DOMAIN);
        hasher.update(&run_id);
        hasher.update(&self.digest()?);
        Ok(*hasher.finalize().as_bytes())
    }

    pub fn backup_root(&self) -> &Path {
        &self.backup_root
    }

    pub fn restore_root(&self) -> &Path {
        &self.restore_root
    }

    pub fn learned_sparse(&self) -> Option<&LearnedSparseConfigDocument> {
        self.learned_sparse.as_ref()
    }

    fn canonical_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(256);
        bytes.extend_from_slice(CONFIG_DOMAIN);
        put_path(&mut bytes, &self.database_root)?;
        put_path(&mut bytes, &self.backup_root)?;
        put_path(&mut bytes, &self.restore_root)?;
        bytes.extend_from_slice(&self.max_text_bytes.to_le_bytes());
        bytes.extend_from_slice(&self.embedding_dimensions.to_le_bytes());
        match &self.learned_sparse {
            None => bytes.push(0),
            Some(document) => {
                bytes.push(1);
                bytes.extend_from_slice(&document.digest());
            }
        }
        Ok(bytes)
    }
}

pub fn expected_formats_digest() -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(FORMAT_SET_DOMAIN);
    hasher.update(b"database-root\0");
    hasher.update(&cogniviumdb::database_root_format_digest());
    hasher.update(b"paged-vector\0");
    hasher.update(&PAGED_VECTOR_FORMAT.major.to_le_bytes());
    hasher.update(&PAGED_VECTOR_FORMAT.minor.to_le_bytes());
    hasher.update(b"\0soak-control\0");
    hasher.update(&cognivium_soak_certification::control_formats_digest());
    *hasher.finalize().as_bytes()
}

/// Shared supervisor/worker admission; no filesystem or model access.
pub fn validate_expected_formats(plan: &SoakPlan) -> cognivium_common::Result<()> {
    if plan.expected_formats_digest != expected_formats_digest() {
        return Err(cognivium_common::StableError::new(
            "SOAK_UNSUPPORTED_FORMAT",
            "expected format set differs from this executable; initialize a new run",
        ));
    }
    Ok(())
}

fn put_path(output: &mut Vec<u8>, path: &Path) -> Result<()> {
    let value = path.as_os_str().as_bytes();
    let length = u32::try_from(value.len())
        .map_err(|_| AppError::limit("runtime path exceeds the canonical format"))?;
    output.extend_from_slice(&length.to_le_bytes());
    output.extend_from_slice(value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_digest_is_nonzero_and_pinned_to_vector_1_3() {
        assert_ne!(expected_formats_digest(), [0; 32]);
        assert_eq!(
            (PAGED_VECTOR_FORMAT.major, PAGED_VECTOR_FORMAT.minor),
            (1, 3)
        );
    }

    #[test]
    fn format_admission_rejects_legacy_labels_and_any_digest_bit_change() {
        use crate::cli::{Cli, Command};
        use clap::Parser;
        let cli = Cli::try_parse_from([
            "cognivium-soak",
            "init",
            "--control-root",
            "/control",
            "--database-root",
            "/database",
            "--backup-root",
            "/backups",
            "--restore-root",
            "/restores",
            "--revision",
            "0123456789012345678901234567890123456789",
        ])
        .unwrap();
        let Command::Init(args) = cli.command else {
            panic!("init arguments");
        };
        let workload = crate::profile::build_workload(&args).unwrap();
        let mut plan = crate::profile::build_plan(&args, &workload, [7; 32], [9; 16]).unwrap();
        validate_expected_formats(&plan).unwrap();
        let current = plan.expected_formats_digest;
        let mut old = blake3::Hasher::new();
        old.update(b"cognivium-soak-expected-format-set-v1");
        old.update(b"database-root\0major=1\0paged-vector\0");
        old.update(&1_u16.to_le_bytes());
        old.update(&3_u16.to_le_bytes());
        old.update(b"\0soak-plan=1.0\0soak-workload=1.0\0soak-event=1.1\0");
        plan.expected_formats_digest = *old.finalize().as_bytes();
        assert_ne!(plan.expected_formats_digest, current);
        assert_eq!(
            validate_expected_formats(&plan).unwrap_err().code,
            "SOAK_UNSUPPORTED_FORMAT"
        );
        for bit in 0..256 {
            plan.expected_formats_digest = current;
            plan.expected_formats_digest[bit / 8] ^= 1 << (bit % 8);
            assert_eq!(
                validate_expected_formats(&plan).unwrap_err().code,
                "SOAK_UNSUPPORTED_FORMAT"
            );
        }
        plan.expected_formats_digest = current;
        validate_expected_formats(&plan).unwrap();
    }

    #[test]
    fn sparse_runtime_is_bound_to_plan_and_shared_with_restored_database() {
        use clap::Parser;
        let cli = crate::cli::Cli::try_parse_from([
            "cognivium-soak",
            "init",
            "--control-root",
            "/control",
            "--database-root",
            "/database",
            "--backup-root",
            "/backups",
            "--restore-root",
            "/restores",
            "--revision",
            "0123456789012345678901234567890123456789",
        ])
        .unwrap();
        let crate::cli::Command::Init(args) = cli.command else {
            panic!("init arguments")
        };
        let workload = crate::profile::build_workload(&args).unwrap();
        let roots = RuntimeRoots {
            control: "/control".into(),
            database: "/database".into(),
            backups: "/backups".into(),
            restores: "/restores".into(),
            volatile_test_only: false,
        };
        let document = LearnedSparseConfigDocument::parse(
            include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/examples/config/learned-sparse.json"
            )),
            &Default::default(),
        )
        .unwrap();
        let disabled = RuntimeConfig::new(&roots, &workload, None).unwrap();
        assert!(disabled.database_config().unwrap().learned_sparse.is_none());
        let enabled = RuntimeConfig::new(&roots, &workload, Some(document.clone())).unwrap();
        assert_ne!(disabled.digest().unwrap(), enabled.digest().unwrap());
        let plan = crate::profile::build_plan(&args, &workload, enabled.digest().unwrap(), [9; 16])
            .unwrap();
        enabled.validate_plan(&plan).unwrap();
        assert!(disabled.validate_plan(&plan).is_err());
        let db = enabled.database_config().unwrap();
        let restored = enabled
            .restored_database_config(Path::new("/restores/one"))
            .unwrap();
        assert_eq!(db.learned_sparse.as_ref(), Some(document.runtime()));
        assert_eq!(db.learned_sparse, restored.learned_sparse);
        assert_eq!(restored.data_dir, Path::new("/restores/one"));
        let mut changed = document.runtime().clone();
        changed.query_timeout_millis += 1;
        let changed = LearnedSparseConfigDocument::new(changed, &Default::default()).unwrap();
        let changed = RuntimeConfig::new(&roots, &workload, Some(changed)).unwrap();
        assert!(changed.validate_plan(&plan).is_err());
        assert_ne!(
            changed.database_identity(plan.run_id).unwrap(),
            enabled.database_identity(plan.run_id).unwrap()
        );
        let bytes = disabled.canonical_bytes().unwrap();
        let mut legacy = b"cognivium-soak-runtime-config-v1".to_vec();
        legacy.extend_from_slice(&bytes[CONFIG_DOMAIN.len()..bytes.len() - 1]);
        assert_ne!(
            disabled.digest().unwrap(),
            *blake3::hash(&legacy).as_bytes()
        );
    }
}
