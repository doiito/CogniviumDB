use clap::Args;
use cogniviumdb::ArtifactPurgeConfig;

#[derive(Debug, Clone, Args)]
pub(super) struct ArtifactPurgeOptions {
    /// Enable bounded physical quarantine cleanup on maintenance ticks.
    #[arg(id = "artifact_purge_enabled", long = "artifact-purge-enabled", env = "COGNIVIUM_ARTIFACT_PURGE_ENABLED",
        default_value_t = false, action = clap::ArgAction::Set)]
    enabled: bool,
    /// Global cutoff; lowering this can make old quarantine eligible sooner.
    #[arg(
        id = "artifact_purge_grace_seconds",
        long = "artifact-purge-grace-seconds",
        env = "COGNIVIUM_ARTIFACT_PURGE_GRACE_SECONDS",
        default_value_t = 31_536_000
    )]
    grace_seconds: u64,
    #[arg(
        id = "artifact_purge_window_candidates",
        long = "artifact-purge-window-candidates",
        env = "COGNIVIUM_ARTIFACT_PURGE_WINDOW_CANDIDATES",
        default_value_t = 256
    )]
    window_candidates: usize,
    #[arg(
        id = "artifact_purge_batch_limit",
        long = "artifact-purge-batch-limit",
        env = "COGNIVIUM_ARTIFACT_PURGE_BATCH_LIMIT",
        default_value_t = 16
    )]
    batch_limit: u32,
    #[arg(
        id = "artifact_purge_cycle_interval_millis",
        long = "artifact-purge-cycle-interval-millis",
        env = "COGNIVIUM_ARTIFACT_PURGE_CYCLE_INTERVAL_MILLIS",
        default_value_t = 60_000
    )]
    cycle_interval_millis: u64,
}

impl ArtifactPurgeOptions {
    pub(super) fn config(&self) -> cognivium_common::Result<ArtifactPurgeConfig> {
        let config = ArtifactPurgeConfig {
            enabled: self.enabled,
            grace_seconds: self.grace_seconds,
            window_candidates: self.window_candidates,
            batch_limit: self.batch_limit,
            cycle_interval_millis: self.cycle_interval_millis,
        };
        config.validate().map_err(|error| {
            cognivium_common::StableError::new("INVALID_ARTIFACT_PURGE_POLICY", error.to_string())
        })?;
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Cli, Command, database_config};
    use clap::Parser;
    use cogniviumdb::ArtifactPurgeConfig;

    fn parse(extra: &[&str]) -> Result<ArtifactPurgeConfig, Box<dyn std::error::Error>> {
        let mut args = vec!["cogniviumd", "verify", "--data-dir", "unused"];
        args.extend_from_slice(extra);
        let Command::Verify { data_dir, storage } = Cli::try_parse_from(args)?.command else {
            unreachable!()
        };
        Ok(database_config(data_dir, &storage)?.artifact_purge)
    }

    #[test]
    fn defaults_are_disabled_and_shorter_grace_requires_explicit_configuration() {
        assert_eq!(parse(&[]).unwrap(), ArtifactPurgeConfig::default());
        assert!(parse(&["--artifact-purge-enabled"]).is_err());
        assert!(parse(&["--artifact-purge-enabled", "yes"]).is_err());
        let configured = parse(&[
            "--artifact-purge-enabled",
            "true",
            "--artifact-purge-grace-seconds",
            "3600",
            "--artifact-purge-window-candidates",
            "7",
            "--artifact-purge-batch-limit",
            "2",
            "--artifact-purge-cycle-interval-millis",
            "1000",
        ])
        .unwrap();
        assert_eq!(
            configured,
            ArtifactPurgeConfig {
                enabled: true,
                grace_seconds: 3600,
                window_candidates: 7,
                batch_limit: 2,
                cycle_interval_millis: 1000,
            }
        );
    }

    #[test]
    fn every_bound_is_validated_even_when_disabled_before_database_creation() {
        for (option, low, valid_low, valid_high, high) in [
            (
                "--artifact-purge-grace-seconds",
                "3599",
                "3600",
                "31536000",
                "31536001",
            ),
            (
                "--artifact-purge-window-candidates",
                "0",
                "1",
                "65536",
                "65537",
            ),
            ("--artifact-purge-batch-limit", "0", "1", "4096", "4097"),
            (
                "--artifact-purge-cycle-interval-millis",
                "999",
                "1000",
                "86400000",
                "86400001",
            ),
        ] {
            assert!(parse(&[option, low]).is_err());
            assert!(parse(&[option, high]).is_err());
            assert!(parse(&[option, valid_low]).is_ok());
            assert!(parse(&[option, valid_high]).is_ok());
        }
    }
}
