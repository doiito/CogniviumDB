//! Explicit local execution policy, not a durable format or request option.
use clap::Args;
use cognivium_retention_runtime::RetentionPublicationPolicy;

#[derive(Debug, Clone, Args)]
pub(super) struct RetentionBuildOptions {
    /// Opt in to joined final-file syncs before Manifest. Includes the caller
    /// thread; 1..=8. Omission keeps immediate per-file durability.
    #[arg(
        long = "retention-build-sync-participants",
        env = "COGNIVIUM_RETENTION_BUILD_SYNC_PARTICIPANTS"
    )]
    participants: Option<usize>,
    /// Rebuild private intermediate sort runs after restart instead of syncing
    /// each run. Final artifacts and Ready publication remain fully durable.
    #[arg(
        long = "retention-build-recomputable-sort-runs",
        env = "COGNIVIUM_RETENTION_BUILD_RECOMPUTABLE_SORT_RUNS",
        default_value_t = false
    )]
    recomputable_sort_runs: bool,
}

impl RetentionBuildOptions {
    pub(super) fn participants(&self) -> cognivium_common::Result<Option<usize>> {
        if let Some(participants) = self.participants {
            RetentionPublicationPolicy::Batched { participants }.validate()?;
        }
        Ok(self.participants)
    }

    pub(super) const fn recomputable_sort_runs(&self) -> bool {
        self.recomputable_sort_runs
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Cli, Command, database_config};
    use clap::{CommandFactory, Parser};

    fn parse(extra: &[&str]) -> Result<(Option<usize>, bool), Box<dyn std::error::Error>> {
        let mut args = vec!["cogniviumd", "verify", "--data-dir", "unused"];
        args.extend_from_slice(extra);
        let Command::Verify { data_dir, storage } = Cli::try_parse_from(args)?.command else {
            unreachable!()
        };
        let runtime = database_config(data_dir, &storage)?.retention_runtime;
        Ok((
            runtime.build_sync_participants,
            runtime.build_recomputable_sort_runs,
        ))
    }

    #[test]
    fn omitted_policy_stays_immediate_and_explicit_participants_are_bounded() {
        assert_eq!(parse(&[]).unwrap(), (None, false));
        for value in ["1", "4", "8"] {
            assert_eq!(
                parse(&["--retention-build-sync-participants", value]).unwrap(),
                (Some(value.parse().unwrap()), false)
            );
        }
        for value in ["0", "9", "-1", "18446744073709551616", "auto", ""] {
            assert!(
                parse(&["--retention-build-sync-participants", value]).is_err(),
                "{value}"
            );
        }
    }

    #[test]
    fn recomputable_runs_require_explicit_flag_and_are_independent_of_final_sync() {
        assert_eq!(
            parse(&["--retention-build-recomputable-sort-runs"]).unwrap(),
            (None, true)
        );
        assert_eq!(
            parse(&[
                "--retention-build-sync-participants",
                "4",
                "--retention-build-recomputable-sort-runs",
            ])
            .unwrap(),
            (Some(4), true)
        );
        assert!(parse(&["--retention-build-recomputable-sort-runs=true"]).is_err());
    }

    #[test]
    fn all_shared_commands_expose_the_same_optional_environment_binding() {
        let command = Cli::command();
        for name in ["serve", "verify", "backup"] {
            let command = command.find_subcommand(name).unwrap();
            let argument = command
                .get_arguments()
                .find(|arg| arg.get_long() == Some("retention-build-sync-participants"))
                .unwrap();
            assert_eq!(
                argument.get_env().unwrap(),
                "COGNIVIUM_RETENTION_BUILD_SYNC_PARTICIPANTS"
            );
            assert!(argument.get_default_values().is_empty());
            let recomputable = command
                .get_arguments()
                .find(|arg| arg.get_long() == Some("retention-build-recomputable-sort-runs"))
                .unwrap();
            assert_eq!(
                recomputable.get_env().unwrap(),
                "COGNIVIUM_RETENTION_BUILD_RECOMPUTABLE_SORT_RUNS"
            );
            assert_eq!(recomputable.get_default_values(), ["false"]);
        }
    }
}
