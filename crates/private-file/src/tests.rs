use super::*;
use std::fs;

#[cfg(unix)]
use std::os::unix::fs::{PermissionsExt, symlink};

const LABEL: &str = "test private source";

#[cfg(unix)]
#[test]
fn governed_host_spi_accounts_all_metadata_and_data_and_rejects_hardlinks() {
    struct Count {
        metadata: usize,
        reads: usize,
    }
    impl PrivateFileIo for Count {
        fn metadata<T>(&mut self, f: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
            self.metadata += 1;
            f()
        }
        fn read_file(&mut self, file: &File, capacity: usize, limit: u64) -> io::Result<Vec<u8>> {
            self.reads += 1;
            DirectFileIo.read_file(file, capacity, limit)
        }
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("host.json");
    write_private(&path, b"{\"safe\":true}\n");
    let mut count = Count {
        metadata: 0,
        reads: 0,
    };
    let result = read_private_bytes_with_io(&path, LABEL, 64, &mut count).unwrap();
    assert_eq!(result.bytes, b"{\"safe\":true}\n");
    assert_eq!((count.metadata, count.reads), (5, 1));
    fs::hard_link(&path, root.path().join("alias")).unwrap();
    let mut count = Count {
        metadata: 0,
        reads: 0,
    };
    assert_eq!(
        read_private_bytes_with_io(&path, LABEL, 64, &mut count)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::Permission
    );
    assert_eq!((count.metadata, count.reads), (1, 0));
}

#[cfg(unix)]
#[test]
fn governed_host_spi_refuses_metadata_before_open_and_rejects_partial_reader_output() {
    struct Refuse;
    impl PrivateFileIo for Refuse {
        fn metadata<T>(&mut self, _: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
            Err(io::Error::other("governed admission refused"))
        }
        fn read_file(&mut self, _: &File, _: usize, _: u64) -> io::Result<Vec<u8>> {
            panic!("read after refused admission")
        }
    }
    struct Partial;
    impl PrivateFileIo for Partial {
        fn metadata<T>(&mut self, f: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
            f()
        }
        fn read_file(&mut self, _: &File, _: usize, _: u64) -> io::Result<Vec<u8>> {
            Ok(b"{}".to_vec())
        }
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("host.json");
    write_private(&path, b"{}  ");
    assert_eq!(
        read_private_bytes_with_io(&path, LABEL, 64, &mut Refuse)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::Metadata
    );
    assert_eq!(
        read_private_bytes_with_io(&path, LABEL, 64, &mut Partial)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::IdentityChanged
    );
}

#[cfg(unix)]
#[test]
fn substitution_with_fifo_between_named_metadata_and_open_never_waits_for_a_writer() {
    struct Replace {
        path: std::path::PathBuf,
        calls: usize,
    }
    impl PrivateFileIo for Replace {
        fn metadata<T>(&mut self, f: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
            self.calls += 1;
            if self.calls == 2 {
                fs::remove_file(&self.path)?;
                rustix::fs::mknodat(
                    rustix::fs::CWD,
                    &self.path,
                    rustix::fs::FileType::Fifo,
                    rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
                    0,
                )
                .map_err(io::Error::from)?;
            }
            f()
        }
        fn read_file(&mut self, _: &File, _: usize, _: u64) -> io::Result<Vec<u8>> {
            panic!("FIFO data read is forbidden")
        }
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("host.json");
    write_private(&path, b"{}");
    assert_eq!(
        read_private_bytes_with_io(
            &path,
            LABEL,
            64,
            &mut Replace {
                path: path.clone(),
                calls: 0
            }
        )
        .unwrap_err()
        .kind(),
        PrivateFileErrorKind::NotRegular
    );
}

#[cfg(unix)]
fn write_private(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

#[cfg(unix)]
#[test]
fn private_json_and_token_reads_are_bounded_stable_and_redacted() {
    let root = tempfile::tempdir().unwrap();
    let json_path = root.path().join("grants.json");
    write_private(&json_path, b"{\n\t\"value\": true\n}\n");
    let snapshot = read_private_json_configuration(&json_path, LABEL, 64).unwrap();
    assert_eq!(snapshot.text, "{\n\t\"value\": true\n}");
    assert!(!format!("{snapshot:?}").contains("value"));
    assert_eq!(
        inspect_private_configuration(&json_path, LABEL, 64).unwrap(),
        snapshot.identity
    );
    let bytes = read_private_bytes(&json_path, LABEL, 64).unwrap();
    assert_eq!(bytes.bytes, b"{\n\t\"value\": true\n}\n");
    assert!(!format!("{bytes:?}").contains("value"));

    let token_path = root.path().join("token");
    write_private(&token_path, b"private-token-123\r\n");
    assert_eq!(
        read_private_token(&token_path, LABEL).unwrap(),
        "private-token-123"
    );
    write_private(&token_path, b"private=invalid\n");
    let error = read_private_token(&token_path, LABEL).unwrap_err();
    assert_eq!(error.kind(), PrivateFileErrorKind::InvalidText);
    assert!(!format!("{error:?} {error}").contains("private=invalid"));
}

#[cfg(unix)]
#[test]
fn private_bytes_preserve_binary_content_and_stable_identity() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("bundle.pem");
    write_private(&path, b"binary\0pem\xff\n");
    let snapshot = read_private_bytes(&path, LABEL, 12).unwrap();
    assert_eq!(snapshot.bytes, b"binary\0pem\xff\n");
    assert_eq!(
        read_private_bytes(&path, LABEL, 11).unwrap_err().kind(),
        PrivateFileErrorKind::TooLarge
    );

    let replacement = root.path().join("replacement");
    write_private(&replacement, b"replacement");
    assert_eq!(
        read_private_bytes_with_open_hook(&path, LABEL, 64, || {
            fs::rename(&replacement, &path).unwrap();
        })
        .unwrap_err()
        .kind(),
        PrivateFileErrorKind::IdentityChanged
    );
}

#[cfg(unix)]
#[test]
fn paths_types_permissions_text_and_size_fail_closed() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source");
    write_private(&path, b"valid");
    assert_eq!(
        read_private_configuration(&path, LABEL, 5).unwrap().text,
        "valid"
    );
    assert_eq!(
        read_private_configuration(&path, LABEL, 4)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::TooLarge
    );
    assert_eq!(
        read_private_configuration(Path::new("relative"), LABEL, 16)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::InvalidPath
    );
    assert_eq!(
        read_private_configuration(root.path(), LABEL, 16)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::NotRegular
    );

    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        read_private_configuration(&path, LABEL, 16)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::Permission
    );
    write_private(&path, b"line\ninside");
    assert_eq!(
        read_private_configuration(&path, LABEL, 32)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::InvalidText
    );
    assert!(read_private_json_configuration(&path, LABEL, 32).is_ok());
    write_private(&path, b"{\0}");
    assert_eq!(
        read_private_json_configuration(&path, LABEL, 32)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::InvalidText
    );

    let alias = root.path().join("alias");
    symlink(&path, &alias).unwrap();
    assert_eq!(
        read_private_json_configuration(&alias, LABEL, 32)
            .unwrap_err()
            .kind(),
        PrivateFileErrorKind::NotRegular
    );
}

#[cfg(unix)]
#[test]
fn replacement_after_open_is_rejected_without_returning_old_or_new_text() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source");
    let replacement = root.path().join("replacement");
    write_private(&path, b"old-private-value");
    write_private(&replacement, b"new-private-value");
    let error = read_private_configuration_with_open_hook(&path, LABEL, 64, || {
        fs::rename(&replacement, &path).unwrap();
    })
    .unwrap_err();
    assert_eq!(error.kind(), PrivateFileErrorKind::IdentityChanged);
    let rendered = format!("{error:?} {error}");
    assert!(!rendered.contains("old-private-value"));
    assert!(!rendered.contains("new-private-value"));
    assert!(!rendered.contains(path.to_str().unwrap()));
}

#[cfg(unix)]
fn semantic_digest(bytes: &[u8]) -> Result<String, ()> {
    let text = std::str::from_utf8(bytes).map_err(|_| ())?;
    let version = if text.contains("\"version\":1") {
        1_u64
    } else if text.contains("\"version\":2") {
        2_u64
    } else if text.contains("\"version\":3") {
        3_u64
    } else {
        return Err(());
    };
    Ok(format!("{version:064x}"))
}

#[cfg(unix)]
fn replacement_request<'a>(
    target: &'a Path,
    identity: &'a PrivateFileIdentity,
    candidate: &'a [u8],
    candidate_digest: &'a str,
) -> PrivateJsonReplacement<'a> {
    PrivateJsonReplacement {
        target,
        expected_identity: identity,
        current_semantic_digest: "0000000000000000000000000000000000000000000000000000000000000001",
        candidate,
        candidate_semantic_digest: candidate_digest,
        archive_namespace: "hook-trust",
        label: LABEL,
        maximum_bytes: 1024,
    }
}

#[cfg(unix)]
#[test]
fn identity_cas_replacement_archives_exact_bytes_and_installs_verified_candidate() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("hook-trust.json");
    let old = br#"{"version":1,"secret":"old-sensitive"}"#;
    let candidate = br#"{"version":2,"secret":"new-sensitive"}"#;
    write_private(&target, old);
    let current = read_private_bytes(&target, LABEL, 1024).unwrap();
    let receipt = replace_private_json_configuration(
        replacement_request(
            &target,
            &current.identity,
            candidate,
            "0000000000000000000000000000000000000000000000000000000000000002",
        ),
        semantic_digest,
    )
    .unwrap();
    assert_eq!(fs::read(&target).unwrap(), candidate);
    let archive = root.path().join(concat!(
        ".cognivium-hook-trust-",
        "0000000000000000000000000000000000000000000000000000000000000001",
        ".archive"
    ));
    assert_eq!(fs::read(archive).unwrap(), old);
    assert_eq!(receipt.installed_bytes, candidate.len() as u64);
    let rendered = format!("{receipt:?}");
    assert!(!rendered.contains("old-sensitive"));
    assert!(!rendered.contains("new-sensitive"));
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 3);
    let lock = root.path().join(".cognivium-hook-trust.lock");
    assert_eq!(fs::read(&lock).unwrap(), b"");
    assert_eq!(
        fs::metadata(lock).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[cfg(unix)]
#[test]
fn every_replacement_boundary_leaves_only_complete_protocol_states() {
    let points = [
        PrivateFileReplacePoint::StagingCreated,
        PrivateFileReplacePoint::StagingWritten,
        PrivateFileReplacePoint::StagingSynchronized,
        PrivateFileReplacePoint::StagingVerified,
        PrivateFileReplacePoint::ArchivePublished,
        PrivateFileReplacePoint::ArchiveSynchronized,
        PrivateFileReplacePoint::ArchiveDirectorySynchronized,
        PrivateFileReplacePoint::TargetRevalidated,
        PrivateFileReplacePoint::TargetReplaced,
        PrivateFileReplacePoint::ParentSynchronized,
        PrivateFileReplacePoint::TargetVerified,
    ];
    for point in points {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("hook-trust.json");
        let old = br#"{"version":1,"secret":"old-sensitive"}"#;
        let candidate = br#"{"version":2,"secret":"new-sensitive"}"#;
        write_private(&target, old);
        let current = read_private_bytes(&target, LABEL, 1024).unwrap();
        let error = replace_private_json_configuration_with_hook(
            replacement_request(
                &target,
                &current.identity,
                candidate,
                "0000000000000000000000000000000000000000000000000000000000000002",
            ),
            semantic_digest,
            |observed| {
                if observed == point {
                    Err(io::Error::other("injected replacement interruption"))
                } else {
                    Ok(())
                }
            },
        )
        .unwrap_err();
        assert_eq!(error.kind(), PrivateFileErrorKind::Fault, "{point:?}");
        let target_bytes = fs::read(&target).unwrap();
        assert!(
            target_bytes == old || target_bytes == candidate,
            "{point:?}"
        );
        for entry in fs::read_dir(root.path()).unwrap() {
            let entry = entry.unwrap();
            let metadata = fs::symlink_metadata(entry.path()).unwrap();
            assert!(metadata.is_file() && !metadata.file_type().is_symlink());
            assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
            let bytes = fs::read(entry.path()).unwrap();
            assert!(
                bytes.is_empty() || bytes == old || bytes == candidate,
                "{point:?}"
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn replacement_detects_identity_race_archive_conflict_and_concurrent_writer() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("hook-trust.json");
    let intruder = root.path().join("intruder.json");
    let old = br#"{"version":1,"secret":"old-sensitive"}"#;
    let unexpected = br#"{"version":3,"secret":"external-sensitive"}"#;
    let candidate = br#"{"version":2,"secret":"new-sensitive"}"#;
    write_private(&target, old);
    write_private(&intruder, unexpected);
    let current = read_private_bytes(&target, LABEL, 1024).unwrap();
    let error = replace_private_json_configuration_with_hook(
        replacement_request(
            &target,
            &current.identity,
            candidate,
            "0000000000000000000000000000000000000000000000000000000000000002",
        ),
        semantic_digest,
        |point| {
            if point == PrivateFileReplacePoint::TargetRevalidated {
                fs::rename(&intruder, &target)?;
            }
            Ok(())
        },
    )
    .unwrap_err();
    assert_eq!(error.kind(), PrivateFileErrorKind::IdentityChanged);
    assert_eq!(fs::read(&target).unwrap(), unexpected);

    write_private(&target, old);
    let current = read_private_bytes(&target, LABEL, 1024).unwrap();
    let archive = root.path().join(concat!(
        ".cognivium-hook-trust-",
        "0000000000000000000000000000000000000000000000000000000000000001",
        ".archive"
    ));
    write_private(&archive, unexpected);
    let error = replace_private_json_configuration(
        replacement_request(
            &target,
            &current.identity,
            candidate,
            "0000000000000000000000000000000000000000000000000000000000000002",
        ),
        semantic_digest,
    )
    .unwrap_err();
    assert_eq!(error.kind(), PrivateFileErrorKind::ArchiveConflict);
    assert_eq!(fs::read(&target).unwrap(), old);

    fs::remove_file(&archive).unwrap();
    let current = read_private_bytes(&target, LABEL, 1024).unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let outcomes = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (candidate, digest) in [
            (
                br#"{"version":2,"secret":"candidate-two"}"#.as_slice(),
                "0000000000000000000000000000000000000000000000000000000000000002",
            ),
            (
                br#"{"version":3,"secret":"candidate-three"}"#.as_slice(),
                "0000000000000000000000000000000000000000000000000000000000000003",
            ),
        ] {
            let barrier = barrier.clone();
            let target = target.clone();
            let identity = current.identity.clone();
            handles.push(scope.spawn(move || {
                barrier.wait();
                replace_private_json_configuration(
                    replacement_request(&target, &identity, candidate, digest),
                    semantic_digest,
                )
            }));
        }
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(
        outcomes.iter().filter(|result| result.is_ok()).count(),
        1,
        "{outcomes:?}"
    );
    assert_eq!(
        outcomes.iter().filter(|result| result.is_err()).count(),
        1,
        "{outcomes:?}"
    );
    let installed = fs::read(&target).unwrap();
    assert!(
        installed == br#"{"version":2,"secret":"candidate-two"}"#
            || installed == br#"{"version":3,"secret":"candidate-three"}"#
    );
}

#[cfg(unix)]
#[test]
fn replacement_rejects_untrusted_parent_hardlink_and_invalid_candidate() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("hook-trust.json");
    let old = br#"{"version":1}"#;
    let candidate = br#"{"version":2}"#;
    write_private(&target, old);
    let current = read_private_bytes(&target, LABEL, 1024).unwrap();
    fs::hard_link(&target, root.path().join("alias")).unwrap();
    assert_eq!(
        replace_private_json_configuration(
            replacement_request(
                &target,
                &current.identity,
                candidate,
                "0000000000000000000000000000000000000000000000000000000000000002",
            ),
            semantic_digest,
        )
        .unwrap_err()
        .kind(),
        PrivateFileErrorKind::Permission
    );
    fs::remove_file(root.path().join("alias")).unwrap();
    let current = read_private_bytes(&target, LABEL, 1024).unwrap();
    assert_eq!(
        replace_private_json_configuration(
            replacement_request(
                &target,
                &current.identity,
                b"not-json",
                "0000000000000000000000000000000000000000000000000000000000000002",
            ),
            semantic_digest,
        )
        .unwrap_err()
        .kind(),
        PrivateFileErrorKind::Validation
    );
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o777)).unwrap();
    assert_eq!(
        replace_private_json_configuration(
            replacement_request(
                &target,
                &current.identity,
                candidate,
                "0000000000000000000000000000000000000000000000000000000000000002",
            ),
            semantic_digest,
        )
        .unwrap_err()
        .kind(),
        PrivateFileErrorKind::Permission
    );
}
