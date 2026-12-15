use clap::Args;
use cogniviumdb::StorageReencryptionConfig;

#[derive(Debug, Clone, Args)]
pub(super) struct StorageReencryptionOptions {
    /// Enable bounded encrypted Storage key migration on maintenance ticks.
    #[arg(
        id = "storage_reencryption_enabled",
        long = "storage-reencryption-enabled",
        env = "COGNIVIUM_STORAGE_REENCRYPTION_ENABLED",
        default_value_t = false,
        action = clap::ArgAction::Set
    )]
    enabled: bool,
}

impl StorageReencryptionOptions {
    pub(super) const fn config(&self) -> StorageReencryptionConfig {
        StorageReencryptionConfig {
            enabled: self.enabled,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Cli, Command, database_config};
    use clap::Parser;
    use cogniviumdb::StorageReencryptionConfig;

    fn parse(extra: &[&str]) -> Result<StorageReencryptionConfig, Box<dyn std::error::Error>> {
        let mut args = vec!["cogniviumd", "verify", "--data-dir", "unused"];
        args.extend_from_slice(extra);
        let Command::Verify { data_dir, storage } = Cli::try_parse_from(args)?.command else {
            unreachable!()
        };
        Ok(database_config(data_dir, &storage)?.storage_reencryption)
    }

    #[test]
    fn default_is_disabled_and_explicit_boolean_enables_reencryption() {
        assert_eq!(parse(&[]).unwrap(), StorageReencryptionConfig::default());
        assert!(parse(&["--storage-reencryption-enabled"]).is_err());
        assert!(parse(&["--storage-reencryption-enabled", "yes"]).is_err());
        assert_eq!(
            parse(&["--storage-reencryption-enabled", "true"]).unwrap(),
            StorageReencryptionConfig { enabled: true }
        );
    }
}
