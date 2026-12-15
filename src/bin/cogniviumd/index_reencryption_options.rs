use clap::Args;
use cogniviumdb::IndexReencryptionConfig;
use cogniviumdb::engine::{
    DEFAULT_INDEX_REENCRYPTION_CATALOG_SCAN_CANDIDATES, DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
    DEFAULT_INDEX_REENCRYPTION_TIMEOUT_MILLIS,
};

#[derive(Debug, Clone, Args)]
pub(super) struct IndexReencryptionOptions {
    /// Enable bounded encrypted Index key migration on maintenance ticks.
    #[arg(
        id = "index_reencryption_enabled",
        long = "index-reencryption-enabled",
        env = "COGNIVIUM_INDEX_REENCRYPTION_ENABLED",
        default_value_t = false,
        action = clap::ArgAction::Set
    )]
    enabled: bool,
    /// Catalog authority records examined in one bounded scheduler page.
    #[arg(
        long = "index-reencryption-catalog-scan-candidates",
        env = "COGNIVIUM_INDEX_REENCRYPTION_CATALOG_SCAN_CANDIDATES",
        default_value_t = DEFAULT_INDEX_REENCRYPTION_CATALOG_SCAN_CANDIDATES
    )]
    catalog_scan_candidates: usize,
    /// Maximum manifest and payload work admitted for one generation tick.
    #[arg(
        long = "index-reencryption-io-budget-bytes",
        env = "COGNIVIUM_INDEX_REENCRYPTION_IO_BUDGET_BYTES",
        default_value_t = DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES
    )]
    io_budget_bytes: u64,
    /// Absolute deadline for one generation audit, migration, or cleanup.
    #[arg(
        long = "index-reencryption-timeout-millis",
        env = "COGNIVIUM_INDEX_REENCRYPTION_TIMEOUT_MILLIS",
        default_value_t = DEFAULT_INDEX_REENCRYPTION_TIMEOUT_MILLIS
    )]
    timeout_millis: u64,
}

impl IndexReencryptionOptions {
    pub(super) const fn config(&self) -> IndexReencryptionConfig {
        IndexReencryptionConfig {
            enabled: self.enabled,
            catalog_scan_candidates: self.catalog_scan_candidates,
            io_budget_bytes: self.io_budget_bytes,
            timeout_millis: self.timeout_millis,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Cli, Command, database_config};
    use clap::Parser;
    use cogniviumdb::IndexReencryptionConfig;

    fn parse(extra: &[&str]) -> Result<IndexReencryptionConfig, Box<dyn std::error::Error>> {
        let mut args = vec!["cogniviumd", "verify", "--data-dir", "unused"];
        args.extend_from_slice(extra);
        let Command::Verify { data_dir, storage } = Cli::try_parse_from(args)?.command else {
            unreachable!()
        };
        Ok(database_config(data_dir, &storage)?.index_reencryption)
    }

    #[test]
    fn default_is_disabled_and_explicit_limits_are_preserved() {
        assert_eq!(parse(&[]).unwrap(), IndexReencryptionConfig::default());
        assert!(parse(&["--index-reencryption-enabled"]).is_err());
        assert!(parse(&["--index-reencryption-enabled", "yes"]).is_err());
        assert_eq!(
            parse(&[
                "--index-reencryption-enabled",
                "true",
                "--index-reencryption-catalog-scan-candidates",
                "7",
                "--index-reencryption-io-budget-bytes",
                "8192",
                "--index-reencryption-timeout-millis",
                "9000",
            ])
            .unwrap(),
            IndexReencryptionConfig {
                enabled: true,
                catalog_scan_candidates: 7,
                io_budget_bytes: 8192,
                timeout_millis: 9000,
            }
        );
    }
}
