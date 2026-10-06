use std::fmt;
use std::path::{Path, PathBuf};

use clap::Args;
use cognivium_common::Result;
use cognivium_resource_governor::ResourceGovernorConfig;
use cogniviumdb::config::LearnedSparseConfigDocument;

/// Shared by daemon maintenance and process-isolated certification commands.
#[derive(Clone, Default, Args)]
pub struct LearnedSparseOptions {
    /// Absolute path to a verified offline sparse runtime JSON configuration.
    #[arg(
        long,
        env = "COGNIVIUM_LEARNED_SPARSE_CONFIG",
        value_name = "ABSOLUTE_PATH"
    )]
    learned_sparse_config: Option<PathBuf>,
}

impl fmt::Debug for LearnedSparseOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LearnedSparseOptions")
            .field("configured", &self.learned_sparse_config.is_some())
            .finish()
    }
}

impl LearnedSparseOptions {
    pub fn path(&self) -> Option<&Path> {
        self.learned_sparse_config.as_deref()
    }

    pub fn load(
        &self,
        resources: &ResourceGovernorConfig,
    ) -> Result<Option<LearnedSparseConfigDocument>> {
        self.path()
            .map(|path| LearnedSparseConfigDocument::load(path, resources))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        sparse: LearnedSparseOptions,
    }

    #[test]
    fn default_is_disabled_without_resource_or_file_access() {
        let resources = ResourceGovernorConfig {
            retained_memory_hard_bytes: 0,
            ..Default::default()
        };
        assert!(
            LearnedSparseOptions::default()
                .load(&resources)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn explicit_path_is_shared_redacted_and_validated() {
        let options = TestCli::try_parse_from([
            "test",
            "--learned-sparse-config",
            "/missing/private-customer-config.json",
        ])
        .unwrap()
        .sparse;
        assert_eq!(
            options.path(),
            Some(Path::new("/missing/private-customer-config.json"))
        );
        assert!(!format!("{options:?}").contains("private-customer"));
        let error = options
            .load(&ResourceGovernorConfig::default())
            .unwrap_err();
        assert_eq!(error.code, "CONFIG_FILE_IO");
        assert!(!error.to_string().contains("private-customer"));
    }
}
