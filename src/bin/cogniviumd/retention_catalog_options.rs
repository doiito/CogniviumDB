//! Deployment policy, shared by serve/verify/backup through StorageTuning.
use clap::Args;
use cogniviumdb::{
    DEFAULT_MAX_RETENTION_BUILDING_GENERATIONS, DEFAULT_MAX_RETENTION_CONFIG_BYTES,
    DEFAULT_MAX_RETENTION_HISTORY_GENERATIONS, DEFAULT_MAX_RETENTION_LIVE_GENERATIONS,
    RetentionCatalogLimits,
};

#[derive(Debug, Clone, Args)]
pub(super) struct RetentionCatalogOptions {
    /// All generations, including reclaimed historical tombstones.
    #[arg(long = "retention-catalog-max-history-generations",
        env = "COGNIVIUM_RETENTION_CATALOG_MAX_HISTORY_GENERATIONS",
        default_value_t = DEFAULT_MAX_RETENTION_HISTORY_GENERATIONS)]
    history: u64,
    /// All non-Reclaimed generations, including Failed.
    #[arg(long = "retention-catalog-max-live-generations",
        env = "COGNIVIUM_RETENTION_CATALOG_MAX_LIVE_GENERATIONS",
        default_value_t = DEFAULT_MAX_RETENTION_LIVE_GENERATIONS)]
    live: u64,
    /// Outstanding Building records, not concurrent build workers.
    #[arg(long = "retention-catalog-max-building-generations",
        env = "COGNIVIUM_RETENTION_CATALOG_MAX_BUILDING_GENERATIONS",
        default_value_t = DEFAULT_MAX_RETENTION_BUILDING_GENERATIONS)]
    building: u64,
    /// Sum of historical config lengths; reclamation does not release it.
    #[arg(long = "retention-catalog-max-config-bytes",
        env = "COGNIVIUM_RETENTION_CATALOG_MAX_CONFIG_BYTES",
        default_value_t = DEFAULT_MAX_RETENTION_CONFIG_BYTES)]
    config_bytes: u64,
}

impl RetentionCatalogOptions {
    pub(super) fn config(&self) -> cognivium_common::Result<RetentionCatalogLimits> {
        let limits = RetentionCatalogLimits {
            maximum_history_generations: self.history,
            maximum_live_generations: self.live,
            maximum_building_generations: self.building,
            maximum_provider_config_bytes: self.config_bytes,
        };
        limits.validate()?;
        Ok(limits)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Cli, Command, database_config};
    use super::*;
    use clap::{CommandFactory, Parser};

    fn parse(extra: &[&str]) -> Result<RetentionCatalogLimits, Box<dyn std::error::Error>> {
        let mut args = vec!["cogniviumd", "verify", "--data-dir", "unused"];
        args.extend_from_slice(extra);
        let Command::Verify { data_dir, storage } = Cli::try_parse_from(args)?.command else {
            unreachable!()
        };
        Ok(database_config(data_dir, &storage)?.retention_catalog_limits)
    }

    #[test]
    fn defaults_and_explicit_small_deployment_policy() {
        assert_eq!(parse(&[]).unwrap(), RetentionCatalogLimits::default());
        assert_eq!(
            parse(&[
                "--retention-catalog-max-history-generations",
                "4",
                "--retention-catalog-max-live-generations",
                "2",
                "--retention-catalog-max-building-generations",
                "1",
                "--retention-catalog-max-config-bytes",
                "8",
            ])
            .unwrap(),
            RetentionCatalogLimits {
                maximum_history_generations: 4,
                maximum_live_generations: 2,
                maximum_building_generations: 1,
                maximum_provider_config_bytes: 8,
            }
        );
    }

    #[test]
    fn invalid_policies_and_unsigned_overflow_are_rejected() {
        for (option, value) in [
            ("--retention-catalog-max-history-generations", "0"),
            ("--retention-catalog-max-live-generations", "0"),
            ("--retention-catalog-max-building-generations", "0"),
            ("--retention-catalog-max-config-bytes", "0"),
            ("--retention-catalog-max-history-generations", "1023"),
            ("--retention-catalog-max-live-generations", "15"),
            ("--retention-catalog-max-building-generations", "1025"),
            (
                "--retention-catalog-max-config-bytes",
                "18446744073709551616",
            ),
            ("--retention-catalog-max-config-bytes", "-1"),
        ] {
            assert!(parse(&[option, value]).is_err(), "{option} {value}");
        }
    }

    #[test]
    fn every_shared_command_exposes_the_same_four_environment_bindings() {
        let command = Cli::command();
        for name in ["serve", "verify", "backup"] {
            let command = command.find_subcommand(name).unwrap();
            for suffix in [
                "HISTORY_GENERATIONS",
                "LIVE_GENERATIONS",
                "BUILDING_GENERATIONS",
                "CONFIG_BYTES",
            ] {
                let env = format!("COGNIVIUM_RETENTION_CATALOG_MAX_{suffix}");
                assert!(
                    command
                        .get_arguments()
                        .any(|arg| arg.get_env().is_some_and(|value| value == env.as_str())),
                    "{name}: {env}"
                );
            }
        }
    }
}
