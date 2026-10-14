use super::*;
use std::fs;

#[cfg(unix)]
use std::os::unix::fs::{PermissionsExt, symlink};

const LABEL: &str = "test private source";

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
