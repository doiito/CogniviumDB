use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use clap::{Args, Parser, Subcommand, ValueEnum};
use cognivium_storage_columnar::PointFilterPolicy;
use cogniviumdb::api::{self, HotRouter};
use cogniviumdb::{
    Database, DatabaseAccessMode, DatabaseConfig, ManagedReplicaService,
    OrderedIdentityProviderKey, PackCompression, PayloadCompression,
};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[cfg(all(feature = "musl-mimalloc", target_env = "musl"))]
#[global_allocator]
static PROCESS_ALLOCATOR: cognivium_process_allocator::MiMalloc =
    cognivium_process_allocator::MiMalloc;

#[path = "cogniviumd/artifact_purge_options.rs"]
mod artifact_purge_options;
#[path = "cogniviumd/authorization_codec.rs"]
mod authorization_codec;
#[path = "cogniviumd/authorization_runtime.rs"]
mod authorization_runtime;
#[path = "cogniviumd/authorization_source.rs"]
mod authorization_source;
#[path = "cogniviumd/encrypted_multi_options.rs"]
mod encrypted_multi_options;
#[path = "cogniviumd/encrypted_options.rs"]
mod encrypted_options;
#[path = "shared/generation_options.rs"]
mod generation_options;
#[path = "shared/hook_trust_operations.rs"]
mod hook_trust_operations;
#[path = "shared/hook_trust_options.rs"]
mod hook_trust_options;
#[cfg(test)]
#[path = "cogniviumd/hook_trust_options/tests.rs"]
mod hook_trust_options_tests;
#[path = "cogniviumd/index_reencryption_options.rs"]
mod index_reencryption_options;
#[path = "shared/learned_sparse_options.rs"]
mod learned_sparse_options;
#[path = "cogniviumd/managed_replica.rs"]
mod managed_replica;
#[path = "cogniviumd/oidc_authorization.rs"]
mod oidc_authorization;
#[path = "cogniviumd/retention_build_options.rs"]
mod retention_build_options;
#[path = "cogniviumd/retention_catalog_options.rs"]
mod retention_catalog_options;
#[path = "cogniviumd/scrub_options.rs"]
mod scrub_options;
#[path = "shared/secret_file.rs"]
mod secret_file;
#[path = "cogniviumd/security_anchor_options.rs"]
mod security_anchor_options;
#[path = "cogniviumd/security_anchor_runtime.rs"]
mod security_anchor_runtime;
#[cfg(test)]
#[path = "cogniviumd/sparse_options_tests.rs"]
mod sparse_options_tests;
#[path = "cogniviumd/storage_reencryption_options.rs"]
mod storage_reencryption_options;
#[path = "cogniviumd/tls_options.rs"]
mod tls_options;
#[path = "cogniviumd/tls_server.rs"]
mod tls_server;
#[path = "cogniviumd/tls_source.rs"]
mod tls_source;

use generation_options::GenerationOptions;
use scrub_options::ScrubOptions;

fn parse_replica_reclaim_interval(value: &str) -> Result<u64, String> {
    let value = value
        .parse::<u64>()
        .map_err(|_| "replica reclaim interval must be an integer".to_owned())?;
    if value == 0 || (1_000..=86_400_000).contains(&value) {
        Ok(value)
    } else {
        Err("replica reclaim interval must be zero or 1000..=86400000".into())
    }
}

fn parse_replica_reclaim_limit(value: &str) -> Result<usize, String> {
    let value = value
        .parse::<usize>()
        .map_err(|_| "replica reclaim limit must be an integer".to_owned())?;
    if (1..=256).contains(&value) {
        Ok(value)
    } else {
        Err("replica reclaim limit must be 1..=256".into())
    }
}

fn parse_ordered_identity_provider(value: &str) -> Result<OrderedIdentityProviderKey, String> {
    OrderedIdentityProviderKey::parse(value).map_err(|error| error.message)
}

#[derive(Debug, Parser)]
#[command(
    name = "cogniviumd",
    version,
    about = "CogniviumDB server and maintenance utility"
)]
struct Cli {
    #[arg(
        long,
        global = true,
        env = "COGNIVIUM_CRC32_KERNEL",
        default_value = "auto"
    )]
    crc32_kernel: cognivium_common::checksum::Crc32Mode,
    #[command(subcommand)]
    command: Command,
}

#[cfg(test)]
mod cli_tests {
    use super::*;
    use cognivium_common::checksum::Crc32Mode;

    #[test]
    fn serve_access_mode_is_explicit_and_defaults_to_writer() {
        let parse = |extra: &[&str]| {
            let mut args = vec![
                "cogniviumd",
                "serve",
                "--data-dir",
                "unused",
                "--api-keys",
                "key=tenant",
            ];
            args.extend_from_slice(extra);
            Cli::try_parse_from(args).unwrap().command
        };
        let mode = |command| match command {
            Command::Serve { access_mode, .. } => access_mode,
            _ => unreachable!(),
        };
        assert!(matches!(mode(parse(&[])), AccessMode::ReadWrite));
        assert!(matches!(
            mode(parse(&["--access-mode", "read-only-replica"])),
            AccessMode::ReadOnlyReplica
        ));
    }

    #[test]
    fn managed_replica_service_is_explicit_and_keeps_direct_read_only_compatible() {
        let parse = |extra: &[&str]| {
            let mut args = vec![
                "cogniviumd",
                "serve",
                "--data-dir",
                "unused",
                "--api-keys",
                "key=tenant",
                "--access-mode",
                "read-only-replica",
            ];
            args.extend_from_slice(extra);
            let Command::Serve {
                managed_replica, ..
            } = Cli::try_parse_from(args).unwrap().command
            else {
                unreachable!()
            };
            managed_replica
        };
        assert!(!parse(&[]));
        assert!(parse(&["--managed-replica"]));
        assert!(
            Cli::try_parse_from([
                "cogniviumd",
                "serve",
                "--api-keys",
                "key=tenant",
                "--replica-reclaim-interval-ms",
                "999",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "cogniviumd",
                "serve",
                "--api-keys",
                "key=tenant",
                "--replica-reclaim-max-generations",
                "257",
            ])
            .is_err()
        );
    }

    #[test]
    fn serve_requires_exactly_one_authorization_source_and_bounds_polling() {
        assert!(
            Cli::try_parse_from([
                "cogniviumd",
                "serve",
                "--api-keys-file",
                "/run/secrets/cognivium-api-keys",
            ])
            .is_ok()
        );
        assert!(Cli::try_parse_from(["cogniviumd", "serve"]).is_err());
        assert!(
            Cli::try_parse_from([
                "cogniviumd",
                "serve",
                "--api-keys",
                "key=tenant",
                "--api-keys-file",
                "/run/secrets/cognivium-api-keys",
            ])
            .is_err()
        );
        for interval in ["249", "300001"] {
            assert!(
                Cli::try_parse_from([
                    "cogniviumd",
                    "serve",
                    "--api-keys-file",
                    "/run/secrets/cognivium-api-keys",
                    "--api-keys-reload-interval-ms",
                    interval,
                ])
                .is_err(),
                "{interval}"
            );
        }
        for interval in ["249", "300001"] {
            assert!(
                Cli::try_parse_from([
                    "cogniviumd",
                    "serve",
                    "--api-keys",
                    "key=tenant",
                    "--tls-reload-interval-ms",
                    interval,
                ])
                .is_err(),
                "{interval}"
            );
        }
    }

    #[test]
    fn encrypted_serve_requires_private_profile_and_one_authorization_source() {
        let base = [
            "cogniviumd",
            "serve-encrypted",
            "--encryption-profile-file",
            "/run/secrets/cognivium-encryption.json",
        ];
        let parsed =
            Cli::try_parse_from(base.into_iter().chain(["--api-keys", "metrics-key=system"]))
                .unwrap();
        let debug = format!("{:?}", parsed.command);
        assert!(!debug.contains("metrics-key"));
        assert!(!debug.contains("cognivium-encryption.json"));
        assert!(
            Cli::try_parse_from([
                "cogniviumd",
                "serve-encrypted",
                "--api-keys",
                "metrics-key=system",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "cogniviumd",
                "serve-encrypted",
                "--encryption-profile-file",
                "/run/secrets/cognivium-encryption.json",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from(base.into_iter().chain([
                "--api-keys",
                "metrics-key=system",
                "--api-keys-file",
                "/run/secrets/api-keys",
            ]))
            .is_err()
        );
        assert!(
            Cli::try_parse_from(base.into_iter().chain([
                "--api-keys",
                "metrics-key=system",
                "--authorization-reload-interval-ms",
                "249",
            ]))
            .is_err()
        );
        for interval in ["249", "300001"] {
            assert!(
                Cli::try_parse_from(base.into_iter().chain([
                    "--api-keys",
                    "metrics-key=system",
                    "--encrypted-maintenance-interval-ms",
                    interval,
                ]))
                .is_err(),
                "{interval}"
            );
        }
        for interval in ["250", "300000"] {
            assert!(
                Cli::try_parse_from(base.into_iter().chain([
                    "--api-keys",
                    "metrics-key=system",
                    "--encrypted-maintenance-interval-ms",
                    interval,
                ]))
                .is_ok(),
                "{interval}"
            );
        }
    }

    #[test]
    fn encrypted_multi_serve_requires_catalog_and_aggregate_memory_and_redacts_paths() {
        let parsed = Cli::try_parse_from([
            "cogniviumd",
            "serve-encrypted-multi",
            "--catalog-file",
            "/run/secrets/database-catalog.json",
            "--aggregate-retained-memory-hard-bytes",
            "8589934592",
        ])
        .unwrap();
        let debug = format!("{:?}", parsed.command);
        assert!(!debug.contains("database-catalog.json"));
        assert!(debug.contains("8589934592"));
        assert!(
            Cli::try_parse_from([
                "cogniviumd",
                "serve-encrypted-multi",
                "--aggregate-retained-memory-hard-bytes",
                "8589934592",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "cogniviumd",
                "serve-encrypted-multi",
                "--catalog-file",
                "/run/secrets/database-catalog.json",
            ])
            .is_err()
        );
    }

    #[test]
    fn signed_and_oidc_sources_are_explicit_and_mutually_exclusive() {
        let sources = [
            ["--api-keys", "test-key=tenant"],
            ["--api-keys-file", "/run/secrets/api-keys"],
            ["--signed-token-trust-file", "/run/secrets/trust.json"],
            ["--oidc-authorization-file", "/run/secrets/oidc.json"],
        ];
        for mask in 0_u8..16 {
            let mut args = vec!["cogniviumd", "serve"];
            for (index, source) in sources.iter().enumerate() {
                if mask & (1 << index) != 0 {
                    args.extend(source);
                }
            }
            assert_eq!(
                Cli::try_parse_from(args).is_ok(),
                mask.count_ones() == 1,
                "source mask {mask}"
            );
        }
        for interval_flag in [
            "--api-keys-reload-interval-ms",
            "--authorization-reload-interval-ms",
        ] {
            for interval in ["249", "250", "300000", "300001"] {
                let result = Cli::try_parse_from([
                    "cogniviumd",
                    "serve",
                    "--signed-token-trust-file",
                    "/run/secrets/trust.json",
                    interval_flag,
                    interval,
                ]);
                assert_eq!(result.is_ok(), matches!(interval, "250" | "300000"));
            }
        }
        assert!(
            Cli::try_parse_from([
                "cogniviumd",
                "serve",
                "--signed-token-trust-file",
                "/run/secrets/trust.json",
                "--api-keys-reload-interval-ms",
                "250",
                "--authorization-reload-interval-ms",
                "250"
            ])
            .is_err()
        );
        let Command::Serve {
            authorization_reload_interval_ms,
            api_keys_reload_interval_ms,
            ..
        } = Cli::try_parse_from([
            "cogniviumd",
            "serve",
            "--signed-token-trust-file",
            "/run/secrets/trust.json",
            "--authorization-reload-interval-ms",
            "257",
        ])
        .unwrap()
        .command
        else {
            unreachable!()
        };
        assert_eq!(authorization_reload_interval_ms, Some(257));
        assert_eq!(api_keys_reload_interval_ms, None);
    }

    #[test]
    fn managed_replica_generation_v2_is_explicit_and_configured() {
        let Command::Serve {
            data_dir, storage, ..
        } = Cli::try_parse_from([
            "cogniviumd",
            "serve",
            "--data-dir",
            "unused",
            "--api-keys",
            "key=tenant",
            "--access-mode",
            "read-only-replica",
            "--managed-replica",
            "--generation-format",
            "flat-v2",
            "--generation-memory-bytes",
            "33554432",
        ])
        .unwrap()
        .command
        else {
            panic!("wrong command")
        };
        let config = database_config(data_dir, &storage).unwrap();
        assert!(matches!(
            config.replication_generation.format,
            cogniviumdb::ReplicationGenerationFormat::V2(
                cogniviumdb::GenerationIntegrityPolicy::FlatV2
            )
        ));
        assert_eq!(config.replication_generation.memory_hard_bytes, 33_554_432);
        assert!(!config.replication_scrub.enabled);
    }

    #[test]
    fn managed_replica_scrub_is_explicit_and_all_limits_reach_config() {
        let Command::Serve {
            data_dir, storage, ..
        } = Cli::try_parse_from([
            "cogniviumd",
            "serve",
            "--data-dir",
            "unused",
            "--api-keys",
            "key=tenant",
            "--access-mode",
            "read-only-replica",
            "--managed-replica",
            "--replica-scrub",
            "--replica-scrub-control-memory-bytes",
            "2097152",
            "--replica-scrub-tree-memory-bytes",
            "33554432",
            "--replica-scrub-payload-bytes",
            "8388608",
            "--replica-scrub-leaves",
            "32",
            "--replica-scrub-files",
            "1",
            "--replica-scrub-sidecar-bytes",
            "16777216",
            "--replica-scrub-sidecar-page-bytes",
            "32768",
            "--replica-scrub-sidecar-cache-slots",
            "4",
            "--replica-scrub-deadline-ms",
            "5000",
            "--replica-scrub-interval-ms",
            "60000",
            "--replica-scrub-failure-backoff-ms",
            "120000",
        ])
        .unwrap()
        .command
        else {
            panic!("wrong command")
        };
        let config = database_config(data_dir, &storage)
            .unwrap()
            .replication_scrub;
        assert!(config.enabled);
        assert_eq!(config.control_memory_hard_bytes, 2_097_152);
        assert_eq!(config.maximum_tree_memory_bytes, 33_554_432);
        assert_eq!(config.maximum_payload_bytes_per_batch, 8_388_608);
        assert_eq!(config.maximum_leaves_per_batch, 32);
        assert_eq!(config.maximum_files_per_batch, 1);
        assert_eq!(config.maximum_sidecar_bytes_per_open, 16_777_216);
        assert_eq!(config.sidecar_page_bytes, 32_768);
        assert_eq!(config.sidecar_cache_slots, 4);
        assert_eq!(config.batch_deadline_millis, 5_000);
        assert_eq!(config.interval_millis, 60_000);
        assert_eq!(config.failure_backoff_millis, 120_000);
    }

    #[test]
    fn ordinary_install_commands_require_source_and_new_output() {
        for name in ["restore", "migrate"] {
            let command = Cli::try_parse_from([
                "cogniviumd",
                name,
                "--source",
                "backup",
                "--output",
                "restored",
                "--expected-commit-seq",
                "23",
            ])
            .unwrap()
            .command;
            let install = match command {
                Command::Restore(args) if name == "restore" => args,
                Command::Migrate(args) if name == "migrate" => args,
                _ => panic!("unexpected command"),
            };
            assert_eq!(install.expected_commit_seq, Some(23));
            assert_eq!(install.source, PathBuf::from("backup"));
            assert_eq!(install.output, PathBuf::from("restored"));
            assert!(Cli::try_parse_from(["cogniviumd", name, "--source", "backup"]).is_err());
        }
    }

    #[test]
    fn replica_seed_requires_explicit_source_and_new_output() {
        let command = Cli::try_parse_from([
            "cogniviumd",
            "replica-seed",
            "--source",
            "backup",
            "--output",
            "replica",
        ])
        .unwrap()
        .command;
        assert!(matches!(
            command,
            Command::ReplicaSeed { source, output }
                if source.as_path() == std::path::Path::new("backup")
                    && output.as_path() == std::path::Path::new("replica")
        ));
    }

    #[test]
    fn verify_index_scrub_limits_reach_validated_database_config() {
        let cli = Cli::try_parse_from([
            "cogniviumd",
            "verify",
            "--data-dir",
            "unused",
            "--index-scrub-io-budget-bytes",
            "123456789",
            "--index-scrub-timeout-millis",
            "654321",
        ])
        .unwrap();
        let Command::Verify { data_dir, storage } = cli.command else {
            panic!("wrong command")
        };
        let config = database_config(data_dir, &storage).unwrap();
        assert_eq!(config.index_scrub_io_budget_bytes, 123_456_789);
        assert_eq!(config.index_scrub_timeout_millis, 654_321);
        assert!(
            config.index_scrub_timeout_millis
                <= cogniviumdb::engine::MAX_INDEX_SCRUB_TIMEOUT_MILLIS
        );
    }

    #[test]
    fn observation_quarantine_ttls_are_explicit_and_zero_disables_them() {
        let cli = Cli::try_parse_from([
            "cogniviumd",
            "verify",
            "--data-dir",
            "unused",
            "--observation-review-ttl-millis",
            "1000",
            "--observation-rejected-ttl-millis",
            "0",
        ])
        .unwrap();
        let Command::Verify { data_dir, storage } = cli.command else {
            panic!("wrong command")
        };
        let config = database_config(data_dir, &storage).unwrap();
        assert_eq!(
            config.observation_quarantine.review_ttl,
            Some(std::time::Duration::from_secs(1))
        );
        assert_eq!(config.observation_quarantine.rejected_ttl, None);
        assert!(config.observation_quarantine.validate().is_ok());
    }

    #[test]
    fn recovery_proof_cli_budget_is_explicit_and_validated() {
        for (budget, valid) in [
            (63, false),
            (64, true),
            (67_108_864, true),
            (1_073_741_825, false),
        ] {
            let cli = Cli::try_parse_from([
                "cogniviumd",
                "verify",
                "--data-dir",
                "unused",
                "--recovery-proof-budget-bytes",
                &budget.to_string(),
            ])
            .unwrap();
            let Command::Verify { data_dir, storage } = cli.command else {
                panic!("wrong command")
            };
            let config = database_config(data_dir, &storage).unwrap();
            assert_eq!(config.recovery.proof_budget_bytes, budget);
            assert_eq!(config.recovery.validate().is_ok(), valid);
        }
    }

    #[test]
    fn process_memory_and_device_io_limits_reach_the_shared_governor() {
        let cli = Cli::try_parse_from([
            "cogniviumd",
            "verify",
            "--data-dir",
            "unused",
            "--process-retained-memory-bytes",
            "3221225472",
            "--query-result-memory-bytes",
            "234881024",
            "--memory-consolidation-memory-bytes",
            "301989888",
            "--ordered-identity-memory-bytes",
            "226492416",
            "--ordered-identity-provider",
            "builtin.ordered.persistent-avl@1",
            "--query-wire-memory-bytes",
            "218103808",
            "--query-page-maximum-sessions",
            "37",
            "--slow-query-millis",
            "1234",
            "--query-page-maximum-rows",
            "73",
            "--query-page-session-ttl-millis",
            "4567",
            "--query-page-maximum-token-bytes",
            "48",
            "--replication-transfer-memory-bytes",
            "201326592",
            "--replication-transfer-max-concurrent-requests",
            "7",
            "--page-codec-session-memory-bytes",
            "402653184",
            "--index-artifact-load-memory-bytes",
            "1073741824",
            "--index-provider-memory-bytes",
            "1610612736",
            "--index-artifact-max-file-bytes",
            "1099511627776",
            "--index-artifact-max-generation-bytes",
            "2199023255552",
            "--index-artifact-emergency-reserve-bytes",
            "805306368",
            "--backup-capacity-emergency-reserve-bytes",
            "671088640",
            "--recovery-pack-capacity-emergency-reserve-bytes",
            "704643072",
            "--wal-capacity-emergency-reserve-bytes",
            "536870912",
            "--wal-recovery-memory-bytes",
            "100663296",
            "--paged-vector-query-memory-bytes",
            "268435456",
            "--paged-fulltext-query-memory-bytes",
            "201326592",
            "--storage-metadata-scan-memory-bytes",
            "50331648",
            "--storage-capacity-emergency-reserve-bytes",
            "603979776",
            "--device-io-label",
            "hdd-0",
            "--device-io-inflight-operations",
            "2",
            "--device-io-inflight-bytes",
            "2097152",
            "--device-io-max-request-bytes",
            "1048576",
            "--device-io-queued-operations",
            "17",
            "--device-io-wait-millis",
            "250",
            "--device-io-deadline-slack-millis",
            "7",
            "--device-io-commit-weight",
            "7",
            "--device-io-interactive-weight",
            "5",
            "--device-io-maintenance-weight",
            "3",
            "--device-io-bulk-weight",
            "1",
        ])
        .unwrap();
        let Command::Verify { data_dir, storage } = cli.command else {
            unreachable!()
        };
        let config = database_config(data_dir, &storage).unwrap();
        assert_eq!(config.storage.metadata_scan_memory_hard_bytes, 50_331_648);
        assert_eq!(
            config.storage.storage_capacity_emergency_reserve_bytes,
            603_979_776
        );
        assert_eq!(config.index_artifact_max_file_bytes, 1_099_511_627_776);
        assert_eq!(
            config.index_artifact_max_generation_bytes,
            2_199_023_255_552
        );
        assert_eq!(config.index_artifact_emergency_reserve_bytes, 805_306_368);
        assert_eq!(config.backup_capacity_emergency_reserve_bytes, 671_088_640);
        assert_eq!(
            config.recovery.pack.capacity_emergency_reserve_bytes,
            704_643_072
        );
        assert_eq!(config.wal.capacity_emergency_reserve_bytes, 536_870_912);
        assert_eq!(config.wal.recovery_memory_hard_bytes, 100_663_296);
        assert_eq!(config.replication_transfer_memory_hard_bytes, 201_326_592);
        assert_eq!(config.replication_transfer_max_concurrent_requests, 7);
        assert_eq!(config.query_pages.maximum_sessions, 37);
        assert_eq!(config.slow_query_millis, 1234);
        assert_eq!(config.query_pages.maximum_page_rows, 73);
        assert_eq!(config.query_pages.session_ttl_millis, 4_567);
        assert_eq!(config.query_pages.maximum_token_bytes, 48);
        assert_eq!(
            config.ordered_identity_provider.to_string(),
            "builtin.ordered.persistent-avl@1"
        );
        let resources = config.resources;
        assert_eq!(resources.retained_memory_hard_bytes, 3_221_225_472);
        assert_eq!(resources.query_result_memory_hard_bytes, 234_881_024);
        assert_eq!(
            resources.memory_consolidation_memory_hard_bytes,
            301_989_888
        );
        assert_eq!(resources.ordered_identity_memory_hard_bytes, 226_492_416);
        assert_eq!(resources.query_wire_memory_hard_bytes, 218_103_808);
        assert_eq!(resources.page_codec_session_hard_bytes, 402_653_184);
        assert_eq!(resources.index_artifact_load_hard_bytes, 1_073_741_824);
        assert_eq!(resources.index_provider_memory_hard_bytes, 1_610_612_736);
        assert_eq!(resources.paged_vector_query_memory_hard_bytes, 268_435_456);
        assert_eq!(
            resources.paged_fulltext_query_memory_hard_bytes,
            201_326_592
        );
        assert_eq!(resources.io.device_label, "hdd-0");
        assert_eq!(resources.io.max_inflight_operations, 2);
        assert_eq!(resources.io.max_inflight_bytes, 2_097_152);
        assert_eq!(resources.io.max_request_bytes, 1_048_576);
        assert_eq!(resources.io.max_queued_operations, 17);
        assert_eq!(resources.io.default_wait_millis, 250);
        assert_eq!(resources.io.deadline_slack_millis, 7);
        assert_eq!(
            resources.io.weights,
            cogniviumdb::IoWeights {
                commit_recovery: 7,
                interactive: 5,
                maintenance: 3,
                bulk: 1,
            }
        );
        resources.validate().unwrap();
    }

    #[test]
    fn ordered_identity_provider_cli_requires_a_complete_canonical_key() {
        for invalid in ["missing-version", "provider@0", " provider@1", "provider@x"] {
            assert!(
                Cli::try_parse_from([
                    "cogniviumd",
                    "verify",
                    "--data-dir",
                    "unused",
                    "--ordered-identity-provider",
                    invalid,
                ])
                .is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn recovery_pack_cli_policy_and_resource_caps_reach_validated_config() {
        let cli = Cli::try_parse_from([
            "cogniviumd",
            "checkpoint",
            "--data-dir",
            "unused",
            "--recovery-pack-compression",
            "adaptive-zstd-level1",
            "--recovery-pack-page-bytes",
            "131072",
            "--recovery-pack-max-record-bytes",
            "1048576",
            "--recovery-pack-max-file-bytes",
            "1073741824",
            "--recovery-pack-max-records",
            "1000000",
            "--recovery-pack-max-directory-entries",
            "4096",
            "--recovery-pack-max-expansion-ratio",
            "32",
            "--recovery-pack-min-compression-savings-bytes",
            "128",
            "--recovery-pack-capacity-emergency-reserve-bytes",
            "805306368",
        ])
        .unwrap();
        let Command::Checkpoint { data_dir, storage } = cli.command else {
            unreachable!()
        };
        let pack = database_config(data_dir, &storage).unwrap().recovery.pack;
        assert_eq!(pack.compression, PackCompression::AdaptiveZstdLevel1);
        assert_eq!(
            (
                pack.page_decoded_bytes,
                pack.max_record_bytes,
                pack.max_file_bytes,
                pack.max_records,
                pack.max_directory_entries,
                pack.max_expansion_ratio,
                pack.min_compression_savings_bytes,
                pack.capacity_emergency_reserve_bytes,
            ),
            (
                131_072,
                1_048_576,
                1_073_741_824,
                1_000_000,
                4096,
                32,
                128,
                805_306_368
            )
        );
        assert!(pack.validate().is_ok());

        let cli = Cli::try_parse_from([
            "cogniviumd",
            "verify",
            "--data-dir",
            "unused",
            "--payload-compression",
            "lz4-fast",
            "--recovery-pack-compression",
            "adaptive-lz4-fast",
        ])
        .unwrap();
        let Command::Verify { data_dir, storage } = cli.command else {
            unreachable!()
        };
        let config = database_config(data_dir, &storage).unwrap();
        assert_eq!(
            config.storage.columnar.payload_compression,
            PayloadCompression::AdaptiveLz4Fast
        );
        assert_eq!(
            config.recovery.pack.compression,
            PackCompression::AdaptiveLz4Fast
        );
        config.storage.validate().unwrap();
        config.recovery.validate().unwrap();
        config.resources.validate().unwrap();
    }

    #[test]
    fn wal_cli_segment_target_reaches_database_config_and_rejects_invalid_limit() {
        for target in ["1024", "4096", "67108864", "1"] {
            let cli = Cli::try_parse_from([
                "cogniviumd",
                "verify",
                "--data-dir",
                "unused",
                "--wal-segment-bytes",
                target,
            ])
            .unwrap();
            let Command::Verify { data_dir, storage } = cli.command else {
                unreachable!()
            };
            let config = database_config(data_dir, &storage).unwrap();
            assert_eq!(config.wal.segment_bytes, target.parse::<u64>().unwrap());
            assert_eq!(config.wal.validate().is_ok(), target != "1");
        }
    }

    #[test]
    fn crc_policy_is_global_for_maintenance_and_rejects_unknown_modes() {
        for command in ["verify", "checkpoint", "checkpoint-range"] {
            let cli = Cli::try_parse_from([
                "cogniviumd",
                command,
                "--data-dir",
                "unused",
                "--crc32-kernel",
                "portable",
            ])
            .unwrap();
            assert_eq!(cli.crc32_kernel, Crc32Mode::Portable);
            assert!(
                Cli::try_parse_from([
                    "cogniviumd",
                    command,
                    "--data-dir",
                    "unused",
                    "--crc32-kernel",
                    "native"
                ])
                .is_err()
            );
        }
        let cli = Cli::try_parse_from([
            "cogniviumd",
            "--crc32-kernel",
            "hardware",
            "backup",
            "--data-dir",
            "unused",
            "--output",
            "unused-backup",
        ])
        .unwrap();
        assert_eq!(cli.crc32_kernel, Crc32Mode::Hardware);
    }

    #[test]
    fn wal_cli_metadata_and_device_caps_are_explicit_bounded_and_keep_defaults() {
        for (manifest, sealed, entries, emergency, valid) in [
            (32 * 1024 * 1024, 32_768, 131_072, 768 * 1024 * 1024, true),
            (1023, 1, 4, 1, false),
            (64 * 1024 * 1024 + 1, 1, 4, 1, false),
            (1024, 0, 4, 1, false),
            (1024, 2, 4, 1, false),
            (1024, 1, 3, 1, false),
            (1024, 1, 4, 0, false),
        ] {
            let cli = Cli::try_parse_from([
                "cogniviumd",
                "verify",
                "--data-dir",
                "unused",
                "--wal-max-manifest-bytes",
                &manifest.to_string(),
                "--wal-max-sealed-segments",
                &sealed.to_string(),
                "--wal-max-directory-entries",
                &entries.to_string(),
                "--wal-capacity-emergency-reserve-bytes",
                &emergency.to_string(),
            ])
            .unwrap();
            let Command::Verify { data_dir, storage } = cli.command else {
                unreachable!()
            };
            let wal = database_config(data_dir, &storage).unwrap().wal;
            assert_eq!(
                (
                    wal.max_manifest_bytes,
                    wal.max_sealed_segments,
                    wal.max_directory_entries,
                    wal.capacity_emergency_reserve_bytes,
                ),
                (manifest, sealed, entries, emergency)
            );
            assert_eq!(wal.validate().is_ok(), valid);
        }
        let cli = Cli::try_parse_from(["cogniviumd", "verify", "--data-dir", "unused"]).unwrap();
        let Command::Verify { data_dir, storage } = cli.command else {
            unreachable!()
        };
        assert_eq!(
            database_config(data_dir, &storage).unwrap().wal,
            cognivium_wal::WalConfig::default()
        );
    }

    #[test]
    fn backup_capacity_emergency_reserve_is_explicit_and_nonzero() {
        for (reserve, valid) in [(805_306_368_u64, true), (1, true), (0, false)] {
            let cli = Cli::try_parse_from([
                "cogniviumd",
                "verify",
                "--data-dir",
                "unused",
                "--backup-capacity-emergency-reserve-bytes",
                &reserve.to_string(),
            ])
            .unwrap();
            let Command::Verify { data_dir, storage } = cli.command else {
                unreachable!()
            };
            let config = database_config(data_dir, &storage).unwrap();
            assert_eq!(config.backup_capacity_emergency_reserve_bytes, reserve);
            assert_eq!(
                cognivium_backup_local::validate_backup_capacity_emergency_reserve_bytes(reserve)
                    .is_ok(),
                valid
            );
        }
    }

    #[test]
    fn storage_capacity_emergency_reserve_is_explicit_and_nonzero() {
        for (reserve, valid) in [(805_306_368_u64, true), (1, true), (0, false)] {
            let cli = Cli::try_parse_from([
                "cogniviumd",
                "verify",
                "--data-dir",
                "unused",
                "--storage-capacity-emergency-reserve-bytes",
                &reserve.to_string(),
            ])
            .unwrap();
            let Command::Verify { data_dir, storage } = cli.command else {
                unreachable!()
            };
            let config = database_config(data_dir, &storage).unwrap();
            assert_eq!(
                config.storage.storage_capacity_emergency_reserve_bytes,
                reserve
            );
            assert_eq!(config.storage.validate().is_ok(), valid);
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CompressionMode {
    Raw,
    #[value(alias = "zstd-level1")]
    AdaptiveZstdLevel1,
    #[value(alias = "lz4-fast")]
    AdaptiveLz4Fast,
}

impl From<CompressionMode> for PayloadCompression {
    fn from(value: CompressionMode) -> Self {
        match value {
            CompressionMode::Raw => Self::Raw,
            CompressionMode::AdaptiveZstdLevel1 => Self::AdaptiveZstdLevel1,
            CompressionMode::AdaptiveLz4Fast => Self::AdaptiveLz4Fast,
        }
    }
}

impl From<CompressionMode> for PackCompression {
    fn from(value: CompressionMode) -> Self {
        match value {
            CompressionMode::Raw => Self::Raw,
            CompressionMode::AdaptiveZstdLevel1 => Self::AdaptiveZstdLevel1,
            CompressionMode::AdaptiveLz4Fast => Self::AdaptiveLz4Fast,
        }
    }
}

#[derive(Debug, Clone, Args)]
struct StorageTuning {
    #[command(flatten)]
    hook_trust: hook_trust_options::HookTrustOptions,
    #[command(flatten)]
    learned_sparse: learned_sparse_options::LearnedSparseOptions,
    #[command(flatten)]
    generation: GenerationOptions,
    #[command(flatten)]
    replication_scrub: ScrubOptions,
    /// New review-required observations expire after this duration; zero retains indefinitely.
    #[arg(
        long,
        env = "COGNIVIUM_OBSERVATION_REVIEW_TTL_MILLIS",
        default_value_t = 30_u64 * 24 * 60 * 60 * 1_000
    )]
    observation_review_ttl_millis: u64,
    /// New rejected observations expire after this duration; zero retains indefinitely.
    #[arg(
        long,
        env = "COGNIVIUM_OBSERVATION_REJECTED_TTL_MILLIS",
        default_value_t = 7_u64 * 24 * 60 * 60 * 1_000
    )]
    observation_rejected_ttl_millis: u64,
    #[arg(
        long,
        env = "COGNIVIUM_PROCESS_RETAINED_MEMORY_BYTES",
        default_value_t = 4_usize * 1024 * 1024 * 1024
    )]
    process_retained_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_QUERY_RESULT_MEMORY_BYTES",
        default_value_t = 256_usize * 1024 * 1024
    )]
    query_result_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_MEMORY_CONSOLIDATION_MEMORY_BYTES",
        default_value_t = cogniviumdb::DEFAULT_MEMORY_CONSOLIDATION_MEMORY_HARD_BYTES
    )]
    memory_consolidation_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_ORDERED_IDENTITY_MEMORY_BYTES",
        default_value_t = 256_usize * 1024 * 1024
    )]
    ordered_identity_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_ORDERED_IDENTITY_PROVIDER",
        default_value = "builtin.ordered.persistent-avl@1",
        value_parser = parse_ordered_identity_provider
    )]
    ordered_identity_provider: OrderedIdentityProviderKey,
    #[arg(
        long,
        env = "COGNIVIUM_QUERY_WIRE_MEMORY_BYTES",
        default_value_t = 256_usize * 1024 * 1024
    )]
    query_wire_memory_bytes: usize,
    /// Slow query threshold in milliseconds, zero disables the warnings.
    #[arg(long, env = "COGNIVIUM_SLOW_QUERY_MILLIS", default_value_t = 1000)]
    slow_query_millis: u64,
    #[arg(
        long,
        env = "COGNIVIUM_QUERY_PAGE_MAXIMUM_SESSIONS",
        default_value_t = 128
    )]
    query_page_maximum_sessions: usize,
    #[arg(long, env = "COGNIVIUM_QUERY_PAGE_MAXIMUM_ROWS", default_value_t = 256)]
    query_page_maximum_rows: usize,
    #[arg(
        long,
        env = "COGNIVIUM_QUERY_PAGE_SESSION_TTL_MILLIS",
        default_value_t = 30_000
    )]
    query_page_session_ttl_millis: u64,
    #[arg(
        long,
        env = "COGNIVIUM_QUERY_PAGE_MAXIMUM_TOKEN_BYTES",
        default_value_t = 64
    )]
    query_page_maximum_token_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_REPLICATION_TRANSFER_MEMORY_BYTES",
        default_value_t = 192_usize * 1024 * 1024
    )]
    replication_transfer_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_REPLICATION_TRANSFER_MAX_CONCURRENT_REQUESTS",
        default_value_t = 16
    )]
    replication_transfer_max_concurrent_requests: usize,
    #[arg(
        long,
        env = "COGNIVIUM_PAGE_CODEC_SESSION_MEMORY_BYTES",
        default_value_t = 512_usize * 1024 * 1024
    )]
    page_codec_session_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_INDEX_ARTIFACT_LOAD_MEMORY_BYTES",
        default_value_t = 1024_usize * 1024 * 1024 + 8 * 1024 * 1024
    )]
    index_artifact_load_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_INDEX_PROVIDER_MEMORY_BYTES",
        default_value_t = 2_usize * 1024 * 1024 * 1024
    )]
    index_provider_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_INDEX_ARTIFACT_MAX_FILE_BYTES",
        default_value_t = 1024_u64 * 1024 * 1024 * 1024
    )]
    index_artifact_max_file_bytes: u64,
    #[arg(
        long,
        env = "COGNIVIUM_INDEX_ARTIFACT_MAX_GENERATION_BYTES",
        default_value_t = 2_u64 * 1024 * 1024 * 1024 * 1024
    )]
    index_artifact_max_generation_bytes: u64,
    #[arg(
        long,
        env = "COGNIVIUM_INDEX_ARTIFACT_EMERGENCY_RESERVE_BYTES",
        default_value_t = 1024_u64 * 1024 * 1024
    )]
    index_artifact_emergency_reserve_bytes: u64,
    #[command(flatten)]
    artifact_purge: artifact_purge_options::ArtifactPurgeOptions,
    #[command(flatten)]
    storage_reencryption: storage_reencryption_options::StorageReencryptionOptions,
    #[command(flatten)]
    index_reencryption: index_reencryption_options::IndexReencryptionOptions,
    #[command(flatten)]
    retention_catalog: retention_catalog_options::RetentionCatalogOptions,
    #[command(flatten)]
    retention_build: retention_build_options::RetentionBuildOptions,
    #[arg(
        long,
        env = "COGNIVIUM_INDEX_SCRUB_IO_BUDGET_BYTES",
        default_value_t = cogniviumdb::engine::DEFAULT_INDEX_SCRUB_IO_BUDGET_BYTES
    )]
    index_scrub_io_budget_bytes: u64,
    #[arg(
        long,
        env = "COGNIVIUM_INDEX_SCRUB_TIMEOUT_MILLIS",
        default_value_t = cogniviumdb::engine::DEFAULT_INDEX_SCRUB_TIMEOUT_MILLIS
    )]
    index_scrub_timeout_millis: u64,
    #[arg(
        long,
        env = "COGNIVIUM_BACKUP_CAPACITY_EMERGENCY_RESERVE_BYTES",
        default_value_t = 1024_u64 * 1024 * 1024
    )]
    backup_capacity_emergency_reserve_bytes: u64,
    #[arg(
        long,
        env = "COGNIVIUM_PAGED_VECTOR_QUERY_MEMORY_BYTES",
        default_value_t = 256_usize * 1024 * 1024
    )]
    paged_vector_query_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_PAGED_FULLTEXT_QUERY_MEMORY_BYTES",
        default_value_t = 256_usize * 1024 * 1024
    )]
    paged_fulltext_query_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_DEVICE_IO_LABEL",
        default_value = "database-root"
    )]
    device_io_label: String,
    #[arg(
        long,
        env = "COGNIVIUM_DEVICE_IO_INFLIGHT_OPERATIONS",
        default_value_t = 4
    )]
    device_io_inflight_operations: usize,
    #[arg(
        long,
        env = "COGNIVIUM_DEVICE_IO_INFLIGHT_BYTES",
        default_value_t = 4_u64 * 1024 * 1024
    )]
    device_io_inflight_bytes: u64,
    #[arg(
        long,
        env = "COGNIVIUM_DEVICE_IO_MAX_REQUEST_BYTES",
        default_value_t = 1024_u64 * 1024
    )]
    device_io_max_request_bytes: u64,
    #[arg(
        long,
        env = "COGNIVIUM_DEVICE_IO_QUEUED_OPERATIONS",
        default_value_t = 4096
    )]
    device_io_queued_operations: usize,
    #[arg(
        long,
        env = "COGNIVIUM_DEVICE_IO_WAIT_MILLIS",
        default_value_t = 30_000
    )]
    device_io_wait_millis: u64,
    #[arg(
        long,
        env = "COGNIVIUM_DEVICE_IO_DEADLINE_SLACK_MILLIS",
        default_value_t = cogniviumdb::DEFAULT_IO_DEADLINE_SLACK_MILLIS
    )]
    device_io_deadline_slack_millis: u64,
    #[arg(long, env = "COGNIVIUM_DEVICE_IO_COMMIT_WEIGHT", default_value_t = 8)]
    device_io_commit_weight: u16,
    #[arg(
        long,
        env = "COGNIVIUM_DEVICE_IO_INTERACTIVE_WEIGHT",
        default_value_t = 4
    )]
    device_io_interactive_weight: u16,
    #[arg(
        long,
        env = "COGNIVIUM_DEVICE_IO_MAINTENANCE_WEIGHT",
        default_value_t = 2
    )]
    device_io_maintenance_weight: u16,
    #[arg(long, env = "COGNIVIUM_DEVICE_IO_BULK_WEIGHT", default_value_t = 1)]
    device_io_bulk_weight: u16,
    #[arg(long, env = "COGNIVIUM_RECOVERY_PROOF_BUDGET_BYTES", default_value_t = 64 * 1024 * 1024)]
    recovery_proof_budget_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_RECOVERY_PACK_COMPRESSION",
        value_enum,
        default_value = "raw"
    )]
    recovery_pack_compression: CompressionMode,
    #[arg(long, env = "COGNIVIUM_RECOVERY_PACK_PAGE_BYTES", default_value_t = 64 * 1024)]
    recovery_pack_page_bytes: usize,
    #[arg(long, env = "COGNIVIUM_RECOVERY_PACK_MAX_RECORD_BYTES", default_value_t = 64 * 1024 * 1024)]
    recovery_pack_max_record_bytes: usize,
    #[arg(long, env = "COGNIVIUM_RECOVERY_PACK_MAX_FILE_BYTES", default_value_t = 1_u64 << 40)]
    recovery_pack_max_file_bytes: u64,
    #[arg(
        long,
        env = "COGNIVIUM_RECOVERY_PACK_CAPACITY_EMERGENCY_RESERVE_BYTES",
        default_value_t = 1024_u64 * 1024 * 1024
    )]
    recovery_pack_capacity_emergency_reserve_bytes: u64,
    #[arg(
        long,
        env = "COGNIVIUM_RECOVERY_PACK_MAX_RECORDS",
        default_value_t = 1_000_000_000
    )]
    recovery_pack_max_records: u64,
    #[arg(
        long,
        env = "COGNIVIUM_RECOVERY_PACK_MAX_DIRECTORY_ENTRIES",
        default_value_t = 65_536
    )]
    recovery_pack_max_directory_entries: usize,
    #[arg(
        long,
        env = "COGNIVIUM_RECOVERY_PACK_MAX_EXPANSION_RATIO",
        default_value_t = 64
    )]
    recovery_pack_max_expansion_ratio: usize,
    #[arg(
        long,
        env = "COGNIVIUM_RECOVERY_PACK_MIN_COMPRESSION_SAVINGS_BYTES",
        default_value_t = 64
    )]
    recovery_pack_min_compression_savings_bytes: usize,
    #[arg(long, env = "COGNIVIUM_WAL_SEGMENT_BYTES", default_value_t = 64 * 1024 * 1024)]
    wal_segment_bytes: u64,
    #[arg(long, env = "COGNIVIUM_WAL_MAX_MANIFEST_BYTES", default_value_t = 16 * 1024 * 1024)]
    wal_max_manifest_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_WAL_MAX_SEALED_SEGMENTS",
        default_value_t = 16_384
    )]
    wal_max_sealed_segments: usize,
    #[arg(
        long,
        env = "COGNIVIUM_WAL_MAX_DIRECTORY_ENTRIES",
        default_value_t = 65_536
    )]
    wal_max_directory_entries: usize,
    #[arg(
        long,
        env = "COGNIVIUM_WAL_RECOVERY_MEMORY_BYTES",
        default_value_t = cognivium_wal::DEFAULT_RECOVERY_MEMORY_HARD_BYTES
    )]
    wal_recovery_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_WAL_CAPACITY_EMERGENCY_RESERVE_BYTES",
        default_value_t = 1024 * 1024 * 1024
    )]
    wal_capacity_emergency_reserve_bytes: u64,
    #[arg(long, env = "COGNIVIUM_FREEZE_ROWS", default_value_t = 65_536)]
    freeze_rows: usize,
    #[arg(
        long,
        env = "COGNIVIUM_MEMTABLE_HARD_ROWS",
        default_value_t = 1_000_000
    )]
    memtable_hard_rows: usize,
    #[arg(long, env = "COGNIVIUM_MAX_BATCH_ROWS", default_value_t = 100_000)]
    max_batch_rows: usize,
    #[arg(long, env = "COGNIVIUM_MAX_COMPACTION_BYTES", default_value_t = 4 * 1024 * 1024 * 1024)]
    max_compaction_bytes: usize,
    #[arg(long, env = "COGNIVIUM_RANGE_SOURCE_SOFT_LIMIT", default_value_t = 4)]
    range_source_soft_limit: usize,
    #[arg(long, env = "COGNIVIUM_RANGE_SOURCE_HARD_LIMIT", default_value_t = 8)]
    range_source_hard_limit: usize,
    #[arg(
        long,
        env = "COGNIVIUM_COMPACTION_PLAN_CANDIDATES",
        default_value_t = 256
    )]
    compaction_plan_candidates: usize,
    #[arg(long, env = "COGNIVIUM_RANGE_WATERMARK_BANDS", default_value_t = 1024)]
    range_watermark_bands: usize,
    #[arg(
        long,
        env = "COGNIVIUM_RANGE_CHECKPOINT_INPUT_FILES",
        default_value_t = 16
    )]
    range_checkpoint_input_files: usize,
    #[arg(long, env = "COGNIVIUM_RANGE_CHECKPOINT_INPUT_BYTES", default_value_t = 4 * 1024 * 1024 * 1024)]
    range_checkpoint_input_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_RANGE_CHECKPOINT_INPUT_ROWS",
        default_value_t = 10_000_000
    )]
    range_checkpoint_input_rows: usize,
    #[arg(long, env = "COGNIVIUM_POINT_FILTER", value_enum, default_value_t = PointFilterMode::Off)]
    point_filter: PointFilterMode,
    #[arg(long, env = "COGNIVIUM_FILTER_CACHE_BYTES", default_value_t = 16 * 1024 * 1024)]
    filter_cache_bytes: usize,
    #[arg(long, env = "COGNIVIUM_FILTER_CACHE_ENTRIES", default_value_t = 16 * 1024)]
    filter_cache_entries: usize,
    #[arg(
        long,
        env = "COGNIVIUM_PAYLOAD_COMPRESSION",
        value_enum,
        default_value_t = CompressionMode::Raw
    )]
    payload_compression: CompressionMode,
    #[arg(
        long,
        env = "COGNIVIUM_PAYLOAD_PAGE_BYTES",
        default_value_t = 32 * 1024
    )]
    payload_page_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_READ_EXTENT_BYTES",
        default_value_t = 1024 * 1024
    )]
    read_extent_bytes: usize,
    #[arg(long, env = "COGNIVIUM_ROW_GROUP_CACHE_BYTES", default_value_t = 64 * 1024 * 1024)]
    row_group_cache_bytes: usize,
    #[arg(long, env = "COGNIVIUM_MEMTABLE_RETAINED_BYTES", default_value_t = 2 * 1024 * 1024 * 1024)]
    memtable_retained_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_STORAGE_METADATA_SCAN_MEMORY_BYTES",
        default_value_t = 64 * 1024 * 1024
    )]
    storage_metadata_scan_memory_bytes: usize,
    #[arg(
        long,
        env = "COGNIVIUM_STORAGE_CAPACITY_EMERGENCY_RESERVE_BYTES",
        default_value_t = 1024 * 1024 * 1024
    )]
    storage_capacity_emergency_reserve_bytes: u64,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum PointFilterMode {
    Off,
    #[value(name = "blocked-bloom-12")]
    BlockedBloom12,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum AccessMode {
    ReadWrite,
    ReadOnlyReplica,
}

impl From<AccessMode> for DatabaseAccessMode {
    fn from(value: AccessMode) -> Self {
        match value {
            AccessMode::ReadWrite => Self::ReadWrite,
            AccessMode::ReadOnlyReplica => Self::ReadOnlyReplica,
        }
    }
}

impl From<PointFilterMode> for PointFilterPolicy {
    fn from(value: PointFilterMode) -> Self {
        match value {
            PointFilterMode::Off => Self::Off,
            PointFilterMode::BlockedBloom12 => Self::blocked_bloom12(),
        }
    }
}

#[derive(Debug, Args)]
struct InstallBackup {
    #[arg(long)]
    source: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long)]
    expected_commit_seq: Option<u64>,
    #[command(flatten)]
    storage: StorageTuning,
}

impl InstallBackup {
    fn run(self, mode: cogniviumdb::BackupInstallMode) -> Result<(), Box<dyn std::error::Error>> {
        let config = database_config(self.output, &self.storage)?;
        let receipt =
            Database::install_backup(config, &self.source, mode, self.expected_commit_seq)?;
        println!("{}", serde_json::to_string_pretty(&receipt)?);
        Ok(())
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    Serve {
        #[arg(long, env = "COGNIVIUM_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "COGNIVIUM_LISTEN", default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        #[command(flatten)]
        tls: tls_options::TlsOptions,
        #[arg(
            long,
            env = "COGNIVIUM_API_KEYS",
            hide_env_values = true,
            required_unless_present_any = ["api_keys_file", "signed_token_trust_file", "oidc_authorization_file"],
            conflicts_with_all = ["api_keys_file", "signed_token_trust_file", "oidc_authorization_file"]
        )]
        api_keys: Option<String>,
        #[arg(
            long,
            env = "COGNIVIUM_API_KEYS_FILE",
            required_unless_present_any = ["api_keys", "signed_token_trust_file", "oidc_authorization_file"],
            conflicts_with_all = ["api_keys", "signed_token_trust_file", "oidc_authorization_file"]
        )]
        api_keys_file: Option<PathBuf>,
        #[arg(long, env = "COGNIVIUM_SIGNED_TOKEN_TRUST_FILE",
            required_unless_present_any = ["api_keys", "api_keys_file", "oidc_authorization_file"],
            conflicts_with_all = ["api_keys", "api_keys_file", "oidc_authorization_file"])]
        signed_token_trust_file: Option<PathBuf>,
        #[arg(long, env = "COGNIVIUM_OIDC_AUTHORIZATION_FILE",
            required_unless_present_any = ["api_keys", "api_keys_file", "signed_token_trust_file"],
            conflicts_with_all = ["api_keys", "api_keys_file", "signed_token_trust_file"])]
        oidc_authorization_file: Option<PathBuf>,
        /// Immutable private host configuration for independent security anchors.
        #[arg(long, env = "COGNIVIUM_SECURITY_ANCHOR_CONTROL_FILE")]
        security_anchor_control_file: Option<PathBuf>,
        #[arg(
            long,
            env = "COGNIVIUM_API_KEYS_RELOAD_INTERVAL_MS",
            conflicts_with = "authorization_reload_interval_ms",
            value_parser = clap::value_parser!(u64).range(250..=300_000)
        )]
        api_keys_reload_interval_ms: Option<u64>,
        #[arg(long, env = "COGNIVIUM_AUTHORIZATION_RELOAD_INTERVAL_MS",
            conflicts_with = "api_keys_reload_interval_ms",
            value_parser = clap::value_parser!(u64).range(250..=300_000))]
        authorization_reload_interval_ms: Option<u64>,
        #[arg(long, env = "COGNIVIUM_MAX_BODY_BYTES", default_value_t = 2 * 1024 * 1024)]
        max_body_bytes: usize,
        #[arg(
            long,
            env = "COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS",
            default_value_t = 1_000
        )]
        index_maintenance_interval_ms: u64,
        #[arg(
            long,
            env = "COGNIVIUM_REPLICA_REFRESH_INTERVAL_MS",
            default_value_t = 1_000,
            value_parser = clap::value_parser!(u64).range(100..=300_000)
        )]
        replica_refresh_interval_ms: u64,
        /// Low-frequency retired generation cleanup; zero disables physical reclamation.
        #[arg(
            long,
            env = "COGNIVIUM_REPLICA_RECLAIM_INTERVAL_MS",
            default_value_t = 60_000,
            value_parser = parse_replica_reclaim_interval
        )]
        replica_reclaim_interval_ms: u64,
        #[arg(
            long,
            env = "COGNIVIUM_REPLICA_RECLAIM_MAX_GENERATIONS",
            default_value_t = 8,
            value_parser = parse_replica_reclaim_limit
        )]
        replica_reclaim_max_generations: usize,
        #[arg(
            long,
            env = "COGNIVIUM_ACCESS_MODE",
            value_enum,
            default_value = "read-write"
        )]
        access_mode: AccessMode,
        /// Interpret data-dir as a managed replica root with online generation refresh.
        #[arg(long, env = "COGNIVIUM_MANAGED_REPLICA", default_value_t = false)]
        managed_replica: bool,
        #[command(flatten)]
        storage: StorageTuning,
    },
    /// Serve only encrypted health and authenticated operational metrics.
    ServeEncrypted(encrypted_options::EncryptedServeOptions),
    /// Serve a bounded static catalog of isolated encrypted databases.
    ServeEncryptedMulti(encrypted_multi_options::EncryptedMultiServeOptions),
    /// Create or refresh one authenticated encrypted history checkpoint offline.
    CheckpointEncrypted(encrypted_options::EncryptedCheckpointCommand),
    /// Audit one encrypted database's authenticated local historical-key dependencies.
    AuditEncryptedKeyDependencies(encrypted_options::EncryptedKeyAuditCommand),
    /// Explicit local host policy/independent-anchor administration.
    SecurityAnchor {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        control_file: PathBuf,
        #[command(subcommand)]
        action: security_anchor_options::Action,
        #[command(flatten)]
        storage: StorageTuning,
    },
    /// Offline operator-owned Hook trust snapshot migration and rotation planning.
    HookTrust {
        #[arg(long)]
        data_dir: PathBuf,
        #[command(subcommand)]
        operation: hook_trust_operations::HookTrustOperation,
        #[command(flatten)]
        storage: StorageTuning,
    },
    /// Read-only backup file integrity. Does not open or repair a database.
    VerifyBackup {
        #[arg(long)]
        directory: PathBuf,
    },
    /// Verify and reopen an ordinary physical backup in a new directory.
    Restore(InstallBackup),
    /// Restore, checkpoint and reopen a supported ordinary backup format in a new directory.
    Migrate(InstallBackup),
    /// Copy a verified physical backup into a new durable replica generation.
    ReplicaSeed {
        #[arg(long)]
        source: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
    Verify {
        #[arg(long)]
        data_dir: PathBuf,
        #[command(flatten)]
        storage: StorageTuning,
    },
    Backup {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[command(flatten)]
        storage: StorageTuning,
    },
    /// Relocate a half-open PHYSICAL storage-key range, preserving the global WAL anchor.
    CheckpointRange {
        #[arg(long)]
        data_dir: PathBuf,
        /// Inclusive full storage key; omitted means unbounded.
        #[arg(long)]
        start: Option<String>,
        /// Exclusive full storage key; omitted means unbounded.
        #[arg(long)]
        end: Option<String>,
        /// Commit watermark; omitted means the current durable logical head.
        #[arg(long)]
        through: Option<u64>,
        #[command(flatten)]
        storage: StorageTuning,
    },
    Checkpoint {
        #[arg(long)]
        data_dir: PathBuf,
        #[command(flatten)]
        storage: StorageTuning,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if cognivium_process_allocator::emit_build_info_if_requested() {
        return Ok(());
    }
    tracing_subscriber::fmt()
        .json()
        .event_format(cogniviumdb::engine::QuerySafeJson)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let cli = Cli::parse();
    let crc32 = cognivium_common::checksum::configure(cli.crc32_kernel)?;
    match cli.command {
        Command::Serve {
            data_dir,
            listen,
            tls,
            api_keys,
            api_keys_file,
            signed_token_trust_file,
            oidc_authorization_file,
            security_anchor_control_file,
            api_keys_reload_interval_ms,
            authorization_reload_interval_ms,
            max_body_bytes,
            index_maintenance_interval_ms,
            replica_refresh_interval_ms,
            replica_reclaim_interval_ms,
            replica_reclaim_max_generations,
            access_mode,
            managed_replica,
            storage,
        } => {
            let prepared_tls = tls.prepare(listen)?;
            let transport_controller = prepared_tls
                .as_ref()
                .map(tls_source::PreparedTls::controller);
            let tls_mode = prepared_tls.as_ref().map(tls_source::PreparedTls::mode);
            let authorization_reload_interval_ms = authorization_reload_interval_ms
                .or(api_keys_reload_interval_ms)
                .unwrap_or(1_000);
            let mut authorization = authorization_runtime::PreparedAuthorization::prepare(
                api_keys,
                api_keys_file,
                signed_token_trust_file,
                oidc_authorization_file,
                std::time::Duration::from_millis(authorization_reload_interval_ms),
            )
            .await?;
            let legacy_owner_entries = authorization.legacy_owner_entries();
            let authorization_policy_generation = authorization.policy_generation();
            let authorization_reload_enabled = authorization.reload_enabled();
            let oidc_startup = authorization.oidc_startup();
            let authorizer = authorization.authorizer();
            if legacy_owner_entries > 0 {
                warn!(
                    legacy_owner_entries,
                    "legacy API key entries grant owner compatibility capabilities"
                );
            }
            let mut config = database_config(data_dir, &storage)?;
            config.access_mode = access_mode.into();
            if managed_replica && !matches!(access_mode, AccessMode::ReadOnlyReplica) {
                return Err("--managed-replica requires --access-mode read-only-replica".into());
            }
            if config.replication_scrub.enabled && !managed_replica {
                return Err("--replica-scrub requires --managed-replica".into());
            }
            let replica_scrub_config = config.replication_scrub;
            let lifecycle_root = config.data_dir.clone();
            let replica_service = if managed_replica {
                Some(Arc::new(ManagedReplicaService::open(config.clone())?))
            } else {
                None
            };
            let database = match &replica_service {
                Some(service) => service.acquire()?.database().clone(),
                None => Arc::new(Database::open(config)?),
            };
            let object_security = match security_anchor_control_file {
                Some(path) => Some(
                    security_anchor_runtime::prepare(database.clone(), path, Some(lifecycle_root))
                        .await?,
                ),
                None => None,
            };
            let listener = tokio::net::TcpListener::bind(listen).await?;
            let maintenance = (index_maintenance_interval_ms > 0
                && database.is_writable())
                .then(|| {
                let database = database.clone();
                tokio::spawn(async move {
                    let mut interval = tokio::time::interval(std::time::Duration::from_millis(
                        index_maintenance_interval_ms,
                    ));
                    interval.tick().await;
                    loop {
                        interval.tick().await;
                        let database = database.clone();
                        match tokio::task::spawn_blocking(move || {
                            database.run_index_maintenance("system")
                        })
                        .await
                        {
                            Ok(Ok(report)) if !report.success => {
                                warn!(reason = ?report.reason_code, "index maintenance was deferred");
                            }
                            Ok(Err(error)) => warn!(%error, "index maintenance failed"),
                            Err(error) => warn!(%error, "index maintenance task failed"),
                            Ok(Ok(_)) => {}
                        }
                    }
                })
            });
            let replica_readiness = Arc::new(AtomicBool::new(true));
            let runtime_security = api::RouterRuntimeSecurity {
                readiness: Some(replica_readiness.clone()),
                transport: transport_controller.clone(),
                object_security: object_security.clone(),
            };
            let router = api::router_with_runtime_security(
                database.clone(),
                authorizer.clone(),
                max_body_bytes,
                runtime_security.clone(),
            );
            let hot_router = HotRouter::new(router);
            let security_task = object_security.map(|control| {
                security_anchor_runtime::Task::spawn(&database, replica_service.clone(), control)
            });
            let replica_refresh = replica_service.map(|service| {
                managed_replica::spawn(
                    service,
                    hot_router.clone(),
                    authorizer.clone(),
                    replica_readiness.clone(),
                    managed_replica::ManagedReplicaTaskConfig {
                        refresh_interval: std::time::Duration::from_millis(
                            replica_refresh_interval_ms,
                        ),
                        reclaim_interval: (replica_reclaim_interval_ms > 0)
                            .then(|| std::time::Duration::from_millis(replica_reclaim_interval_ms)),
                        reclaim_max_generations: replica_reclaim_max_generations,
                        max_body_bytes,
                        runtime_security,
                    },
                )
            });
            let authorization_reload = authorization.spawn_reload();
            let tls_reload = prepared_tls
                .as_ref()
                .map(tls_source::PreparedTls::spawn_reload);
            info!(
                address = %listen,
                architecture = std::env::consts::ARCH,
                crc32_policy = ?crc32.policy,
                crc32_kernel = crc32.backend,
                crc32_hardware_available = crc32.hardware_available,
                crc32_fallback_reason = crc32.fallback_reason,
                observation_review_ttl_millis = storage.observation_review_ttl_millis,
                observation_rejected_ttl_millis = storage.observation_rejected_ttl_millis,
                access_mode = ?access_mode,
                managed_replica,
                replica_refresh_interval_ms,
                replica_reclaim_interval_ms,
                replica_reclaim_max_generations,
                replica_scrub_enabled = replica_scrub_config.enabled,
                replica_scrub_payload_bytes = replica_scrub_config
                    .maximum_payload_bytes_per_batch,
                replica_scrub_leaves = replica_scrub_config.maximum_leaves_per_batch,
                replica_scrub_files = replica_scrub_config.maximum_files_per_batch,
                replica_scrub_interval_ms = replica_scrub_config.interval_millis,
                replica_scrub_failure_backoff_ms = replica_scrub_config.failure_backoff_millis,
                writable = database.is_writable(),
                io_backend = "positioned",
                payload_compression = ?storage.payload_compression,
                payload_page_bytes = storage.payload_page_bytes,
                read_extent_bytes = storage.read_extent_bytes,
                row_group_cache_bytes = storage.row_group_cache_bytes,
                point_filter = ?storage.point_filter,
                filter_cache_bytes = storage.filter_cache_bytes,
                filter_cache_entries = storage.filter_cache_entries,
                range_source_soft_limit = storage.range_source_soft_limit,
                range_source_hard_limit = storage.range_source_hard_limit,
                compaction_plan_candidates = storage.compaction_plan_candidates,
                memtable_retained_bytes = storage.memtable_retained_bytes,
                metadata_scan_memory_bytes = storage.storage_metadata_scan_memory_bytes,
                storage_capacity_emergency_reserve_bytes = storage.storage_capacity_emergency_reserve_bytes,
                wal_recovery_memory_bytes = storage.wal_recovery_memory_bytes,
                process_retained_memory_bytes = storage.process_retained_memory_bytes,
                page_codec_session_memory_bytes = storage.page_codec_session_memory_bytes,
                index_artifact_load_memory_bytes = storage.index_artifact_load_memory_bytes,
                index_provider_memory_bytes = storage.index_provider_memory_bytes,
                index_artifact_max_file_bytes = storage.index_artifact_max_file_bytes,
                index_artifact_max_generation_bytes = storage.index_artifact_max_generation_bytes,
                index_artifact_emergency_reserve_bytes = storage.index_artifact_emergency_reserve_bytes,
                backup_capacity_emergency_reserve_bytes = storage.backup_capacity_emergency_reserve_bytes,
                recovery_pack_capacity_emergency_reserve_bytes = storage.recovery_pack_capacity_emergency_reserve_bytes,
                wal_capacity_emergency_reserve_bytes = storage.wal_capacity_emergency_reserve_bytes,
                paged_vector_query_memory_bytes = storage.paged_vector_query_memory_bytes,
                paged_fulltext_query_memory_bytes = storage.paged_fulltext_query_memory_bytes,
                device_io_label = storage.device_io_label,
                device_io_inflight_operations = storage.device_io_inflight_operations,
                device_io_inflight_bytes = storage.device_io_inflight_bytes,
                device_io_max_request_bytes = storage.device_io_max_request_bytes,
                device_io_queued_operations = storage.device_io_queued_operations,
                authorization_policy_generation,
                authorization_reload_enabled,
                authorization_reload_interval_ms,
                oidc_issuer_count = oidc_startup.as_ref().map(|value| value.0),
                oidc_startup_from_cache = oidc_startup.as_ref().map(|value| value.1),
                oidc_fetch_attempts = oidc_startup.as_ref().map(|value| {
                    let metrics = value.2.snapshot();
                    metrics.discovery_attempts.saturating_add(metrics.jwks_attempts)
                }),
                legacy_owner_entries,
                tls_enabled = transport_controller.is_some(),
                tls_mode = ?tls_mode,
                "CogniviumDB is listening"
            );
            // The active Router (and writable maintenance task when present)
            // own the serving reference. Do not pin generation zero forever.
            drop(database);
            let result = match transport_controller {
                Some(controller) => {
                    tls_server::serve(listener, hot_router, controller, shutdown_signal()).await
                }
                None => {
                    axum::serve(listener, tower::make::Shared::new(hot_router))
                        .with_graceful_shutdown(shutdown_signal())
                        .await
                }
            };
            if let Some(task) = security_task {
                task.shutdown().await;
            }
            if let Some(maintenance) = maintenance {
                maintenance.abort();
            }
            if let Some(replica_refresh) = replica_refresh {
                replica_refresh.abort();
            }
            if let Some(authorization_reload) = authorization_reload {
                authorization_reload.abort();
            }
            if let Some(tls_reload) = tls_reload {
                tls_reload.abort();
            }
            result?;
        }
        Command::ServeEncrypted(options) => encrypted_options::serve(options, crc32).await?,
        Command::ServeEncryptedMulti(options) => {
            encrypted_multi_options::serve(options, crc32).await?
        }
        Command::CheckpointEncrypted(options) => encrypted_options::checkpoint(options).await?,
        Command::AuditEncryptedKeyDependencies(options) => {
            encrypted_options::audit_key_dependencies(options).await?
        }
        Command::SecurityAnchor {
            data_dir,
            control_file,
            action,
            storage,
        } => {
            let database = Arc::new(Database::open(database_config(data_dir, &storage)?)?);
            security_anchor_runtime::run_operator(database, control_file, action).await?;
        }
        Command::HookTrust {
            data_dir,
            operation,
            storage,
        } => {
            let receipt =
                hook_trust_operations::execute(&storage.hook_trust, operation, |candidate| {
                    let database = Database::open(database_config_with_hook_trust(
                        data_dir.clone(),
                        &storage,
                        candidate,
                    )?)?;
                    database.verify()?;
                    Ok::<_, Box<dyn std::error::Error>>(())
                })?;
            println!("{}", serde_json::to_string_pretty(&receipt)?);
        }
        Command::Restore(args) => args.run(cogniviumdb::BackupInstallMode::Restore)?,
        Command::Migrate(args) => args.run(cogniviumdb::BackupInstallMode::Migrate)?,
        Command::VerifyBackup { directory } => {
            let report = cognivium_backup_local::verify(&directory, &Default::default())?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::ReplicaSeed { source, output } => {
            let manifest = cognivium_backup_local::seed_verified_snapshot(
                &source,
                &output,
                &Default::default(),
            )?;
            println!("{}", serde_json::to_string_pretty(&manifest)?);
        }
        Command::Verify { data_dir, storage } => {
            let database = Database::open(database_config(data_dir, &storage)?)?;
            println!("{}", serde_json::to_string_pretty(&database.verify()?)?);
        }
        Command::Backup {
            data_dir,
            output,
            storage,
        } => {
            let database = Database::open(database_config(data_dir, &storage)?)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&database.backup(&output)?)?
            );
        }
        Command::Checkpoint { data_dir, storage } => {
            let database = Database::open(database_config(data_dir, &storage)?)?;
            println!("{}", serde_json::to_string_pretty(&database.checkpoint()?)?);
        }
        Command::CheckpointRange {
            data_dir,
            start,
            end,
            through,
            storage,
        } => {
            let range = cogniviumdb::CheckpointRange {
                start: start.map(cognivium_types::ResourceId::parse).transpose()?,
                end: end.map(cognivium_types::ResourceId::parse).transpose()?,
            };
            range.key_range()?;
            let database = Database::open(database_config(data_dir, &storage)?)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&database.checkpoint_range(&range, through)?)?
            );
        }
    }
    Ok(())
}

fn database_config(
    data_dir: PathBuf,
    tuning: &StorageTuning,
) -> cognivium_common::Result<DatabaseConfig> {
    let hook_trust = tuning.hook_trust.load()?;
    database_config_with_hook_trust(data_dir, tuning, &hook_trust)
}

fn database_config_with_hook_trust(
    data_dir: PathBuf,
    tuning: &StorageTuning,
    hook_trust: &hook_trust_options::ParsedHookTrust,
) -> cognivium_common::Result<DatabaseConfig> {
    let mut config = DatabaseConfig::new(data_dir);
    hook_trust.apply_to(&mut config);
    tuning.generation.apply(&mut config);
    tuning.replication_scrub.apply(&mut config);
    config.observation_quarantine.review_ttl =
        duration_or_disabled(tuning.observation_review_ttl_millis);
    config.observation_quarantine.rejected_ttl =
        duration_or_disabled(tuning.observation_rejected_ttl_millis);
    config.resources.retained_memory_hard_bytes = tuning.process_retained_memory_bytes;
    config.resources.query_result_memory_hard_bytes = tuning.query_result_memory_bytes;
    config.resources.memory_consolidation_memory_hard_bytes =
        tuning.memory_consolidation_memory_bytes;
    config.resources.ordered_identity_memory_hard_bytes = tuning.ordered_identity_memory_bytes;
    config.ordered_identity_provider = tuning.ordered_identity_provider.clone();
    config.resources.query_wire_memory_hard_bytes = tuning.query_wire_memory_bytes;
    config.query_pages.maximum_sessions = tuning.query_page_maximum_sessions;
    config.slow_query_millis = tuning.slow_query_millis;
    config.query_pages.maximum_page_rows = tuning.query_page_maximum_rows;
    config.query_pages.session_ttl_millis = tuning.query_page_session_ttl_millis;
    config.query_pages.maximum_token_bytes = tuning.query_page_maximum_token_bytes;
    config.replication_transfer_memory_hard_bytes = tuning.replication_transfer_memory_bytes;
    config.replication_transfer_max_concurrent_requests =
        tuning.replication_transfer_max_concurrent_requests;
    config.resources.page_codec_session_hard_bytes = tuning.page_codec_session_memory_bytes;
    config.resources.index_artifact_load_hard_bytes = tuning.index_artifact_load_memory_bytes;
    config.resources.index_provider_memory_hard_bytes = tuning.index_provider_memory_bytes;
    config.index_artifact_max_file_bytes = tuning.index_artifact_max_file_bytes;
    config.index_artifact_max_generation_bytes = tuning.index_artifact_max_generation_bytes;
    config.index_artifact_emergency_reserve_bytes = tuning.index_artifact_emergency_reserve_bytes;
    config.artifact_purge = tuning.artifact_purge.config()?;
    config.storage_reencryption = tuning.storage_reencryption.config();
    config.index_reencryption = tuning.index_reencryption.config();
    config.retention_catalog_limits = tuning.retention_catalog.config()?;
    config.retention_runtime.build_sync_participants = tuning.retention_build.participants()?;
    config.retention_runtime.build_recomputable_sort_runs =
        tuning.retention_build.recomputable_sort_runs();
    config.index_scrub_io_budget_bytes = tuning.index_scrub_io_budget_bytes;
    config.index_scrub_timeout_millis = tuning.index_scrub_timeout_millis;
    config.backup_capacity_emergency_reserve_bytes = tuning.backup_capacity_emergency_reserve_bytes;
    config.resources.paged_vector_query_memory_hard_bytes = tuning.paged_vector_query_memory_bytes;
    config.resources.paged_fulltext_query_memory_hard_bytes =
        tuning.paged_fulltext_query_memory_bytes;
    config.resources.io.device_label = tuning.device_io_label.clone();
    config.resources.io.max_inflight_operations = tuning.device_io_inflight_operations;
    config.resources.io.max_inflight_bytes = tuning.device_io_inflight_bytes;
    config.resources.io.max_request_bytes = tuning.device_io_max_request_bytes;
    config.resources.io.max_queued_operations = tuning.device_io_queued_operations;
    config.resources.io.default_wait_millis = tuning.device_io_wait_millis;
    config.resources.io.deadline_slack_millis = tuning.device_io_deadline_slack_millis;
    config.resources.io.weights = cogniviumdb::IoWeights {
        commit_recovery: tuning.device_io_commit_weight,
        interactive: tuning.device_io_interactive_weight,
        maintenance: tuning.device_io_maintenance_weight,
        bulk: tuning.device_io_bulk_weight,
    };
    config.recovery.proof_budget_bytes = tuning.recovery_proof_budget_bytes;
    config.recovery.pack.compression = tuning.recovery_pack_compression.into();
    config.recovery.pack.page_decoded_bytes = tuning.recovery_pack_page_bytes;
    config.recovery.pack.max_record_bytes = tuning.recovery_pack_max_record_bytes;
    config.recovery.pack.max_file_bytes = tuning.recovery_pack_max_file_bytes;
    config.recovery.pack.capacity_emergency_reserve_bytes =
        tuning.recovery_pack_capacity_emergency_reserve_bytes;
    config.recovery.pack.max_records = tuning.recovery_pack_max_records;
    config.recovery.pack.max_directory_entries = tuning.recovery_pack_max_directory_entries;
    config.recovery.pack.max_expansion_ratio = tuning.recovery_pack_max_expansion_ratio;
    config.recovery.pack.min_compression_savings_bytes =
        tuning.recovery_pack_min_compression_savings_bytes;
    config.wal.segment_bytes = tuning.wal_segment_bytes;
    config.wal.max_manifest_bytes = tuning.wal_max_manifest_bytes;
    config.wal.max_sealed_segments = tuning.wal_max_sealed_segments;
    config.wal.max_directory_entries = tuning.wal_max_directory_entries;
    config.wal.recovery_memory_hard_bytes = tuning.wal_recovery_memory_bytes;
    config.wal.capacity_emergency_reserve_bytes = tuning.wal_capacity_emergency_reserve_bytes;
    config.storage.range_source_soft_limit = tuning.range_source_soft_limit;
    config.storage.range_source_hard_limit = tuning.range_source_hard_limit;
    config.storage.max_compaction_plan_candidates = tuning.compaction_plan_candidates;
    config.storage.max_range_watermark_bands = tuning.range_watermark_bands;
    config.storage.max_range_checkpoint_input_files = tuning.range_checkpoint_input_files;
    config.storage.max_range_checkpoint_input_bytes = tuning.range_checkpoint_input_bytes;
    config.storage.max_range_checkpoint_input_rows = tuning.range_checkpoint_input_rows;
    config.storage.freeze_rows = tuning.freeze_rows;
    config.storage.memtable_hard_rows = tuning.memtable_hard_rows;
    config.storage.max_batch_rows = tuning.max_batch_rows;
    config.storage.max_compaction_bytes = tuning.max_compaction_bytes;
    config.storage.columnar.point_filter = tuning.point_filter.into();
    config.storage.columnar.max_filter_cache_bytes = tuning.filter_cache_bytes;
    config.storage.columnar.max_filter_cache_entries = tuning.filter_cache_entries;
    config.storage.columnar.payload_compression = tuning.payload_compression.into();
    config.storage.columnar.payload_page_bytes = tuning.payload_page_bytes;
    config.storage.columnar.max_read_extent_bytes = tuning.read_extent_bytes;
    config.storage.columnar.max_cached_row_group_bytes = tuning.row_group_cache_bytes;
    config.storage.memtable_retained_hard_bytes = tuning.memtable_retained_bytes;
    config.storage.metadata_scan_memory_hard_bytes = tuning.storage_metadata_scan_memory_bytes;
    config.storage.storage_capacity_emergency_reserve_bytes =
        tuning.storage_capacity_emergency_reserve_bytes;
    config.learned_sparse = tuning
        .learned_sparse
        .load(&config.resources)?
        .map(|document| document.runtime().clone());
    Ok(config)
}

fn duration_or_disabled(millis: u64) -> Option<std::time::Duration> {
    (millis != 0).then(|| std::time::Duration::from_millis(millis))
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
