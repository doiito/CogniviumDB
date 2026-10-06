use super::*;
use cogniviumdb::config::LearnedSparseConfigDocument;

fn storage(args: Vec<String>) -> (PathBuf, StorageTuning) {
    match Cli::try_parse_from(args).unwrap().command {
        Command::Serve {
            data_dir, storage, ..
        }
        | Command::Verify { data_dir, storage }
        | Command::Backup {
            data_dir, storage, ..
        }
        | Command::Checkpoint { data_dir, storage }
        | Command::CheckpointRange {
            data_dir, storage, ..
        } => (data_dir, storage),
        _ => panic!("command must open a Database"),
    }
}

#[test]
fn every_database_command_uses_the_same_typed_offline_configuration() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("runtime.json");
    let bytes = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/examples/config/learned-sparse.json"
    ));
    std::fs::write(&path, bytes).unwrap();
    let expected = LearnedSparseConfigDocument::parse(bytes, &Default::default()).unwrap();
    for command in [
        "serve",
        "verify",
        "backup",
        "checkpoint",
        "checkpoint-range",
    ] {
        let data = root.path().join(command);
        let mut args = vec![
            "cogniviumd".into(),
            command.into(),
            "--data-dir".into(),
            data.to_str().unwrap().into(),
            "--learned-sparse-config".into(),
            path.to_str().unwrap().into(),
        ];
        if command == "serve" {
            args.extend(["--api-keys".into(), "test-key=tenant".into()]);
        }
        if command == "backup" {
            args.extend([
                "--output".into(),
                root.path().join("backup-output").to_str().unwrap().into(),
            ]);
        }
        let (data_dir, options) = storage(args.clone());
        let config = database_config(data_dir, &options).unwrap();
        assert_eq!(config.learned_sparse.as_ref(), Some(expected.runtime()));
        assert!(
            !data.exists(),
            "configuration must not load models or create a Database"
        );
        args.extend(["--process-retained-memory-bytes".into(), "1".into()]);
        let (data_dir, options) = storage(args);
        let error = database_config(data_dir, &options).unwrap_err();
        assert_eq!(error.code, "SPARSE_CONFIG_INVALID");
        assert!(!data.exists());
    }
}
