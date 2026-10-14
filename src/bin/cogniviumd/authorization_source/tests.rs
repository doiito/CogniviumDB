#[cfg(unix)]
use std::ffi::OsString;
use std::fs;
#[cfg(unix)]
use std::os::unix::ffi::OsStringExt;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

use cogniviumdb::api::{Action, RequestSecurityContext};

use super::*;
use crate::authorization_codec::{
    MAX_STATIC_BYTES as MAX_CONFIGURATION_BYTES, STATIC_LABEL as SOURCE_LABEL,
};
use crate::secret_file::{read_private_configuration, read_private_configuration_with_open_hook};
use crate::secret_file::{
    read_private_json_configuration, read_private_json_configuration_with_open_hook,
};

fn write_private(path: &std::path::Path, contents: &str) {
    write_private_bytes(path, contents.as_bytes());
}

fn write_private_bytes(path: &std::path::Path, contents: &[u8]) {
    fs::write(path, contents).unwrap();
    #[cfg(unix)]
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn context() -> RequestSecurityContext {
    RequestSecurityContext {
        action: Action::KnowledgeRead,
        purpose: None,
        workspace: None,
        resource_domain: Action::KnowledgeRead.resource_domain(),
    }
}

#[test]
fn source_poll_distinguishes_identity_content_and_candidate() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("keys");
    write_private(&path, "old-key1=tenant|roles=reader|policy_generation=4\n");
    let initial = read_private_configuration(&path, SOURCE_LABEL, MAX_CONFIGURATION_BYTES).unwrap();
    let state = SourceState {
        codec: Arc::new(StaticKeyCodec),
        path: path.clone(),
        identity: initial.identity,
        content_digest: *blake3::hash(initial.text.as_bytes()).as_bytes(),
    };
    assert!(matches!(
        poll_source(&state, false).unwrap(),
        PollResult::Unchanged
    ));

    let replacement = directory.path().join("replacement");
    write_private(
        &replacement,
        "old-key1=tenant|roles=reader|policy_generation=4\n",
    );
    fs::rename(&replacement, &path).unwrap();
    assert!(matches!(
        poll_source(&state, false).unwrap(),
        PollResult::Equivalent { .. }
    ));

    let replacement = directory.path().join("replacement");
    write_private(
        &replacement,
        "new-key1=tenant|roles=reader|policy_generation=5\n",
    );
    fs::rename(&replacement, &path).unwrap();
    let PollResult::Candidate { provider, .. } = poll_source(&state, false).unwrap() else {
        panic!("new content was not parsed as a candidate")
    };
    assert_eq!(provider.authorizer.policy_generation(), 5);
    assert!(
        provider
            .authorizer
            .authorize(b"new-key1", &context(), 1)
            .is_ok()
    );
}

#[test]
fn private_configuration_rejects_unsafe_files_and_content() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("keys");
    assert!(
        read_private_configuration(std::path::Path::new("relative-keys"), SOURCE_LABEL, 1024,)
            .is_err()
    );
    assert!(read_private_configuration(directory.path(), SOURCE_LABEL, 1024).is_err());
    #[cfg(unix)]
    assert!(
        read_private_configuration(
            &directory
                .path()
                .join(OsString::from_vec(b"invalid-\xff-path".to_vec())),
            SOURCE_LABEL,
            1024,
        )
        .is_err()
    );

    write_private(&path, "valid-key=tenant");
    assert!(read_private_configuration(&path, SOURCE_LABEL, 1024).is_ok());
    #[cfg(unix)]
    {
        for invalid_mode in [0o000, 0o200, 0o440, 0o640, 0o644, 0o700] {
            fs::set_permissions(&path, fs::Permissions::from_mode(invalid_mode)).unwrap();
            assert!(
                read_private_configuration(&path, SOURCE_LABEL, 1024).is_err(),
                "mode {invalid_mode:o} must be rejected"
            );
        }
        fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
        assert!(read_private_configuration(&path, SOURCE_LABEL, 1024).is_ok());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(read_private_configuration(&path, SOURCE_LABEL, 1024).is_ok());
    }

    write_private(&path, "valid-key=tenant\n");
    assert_eq!(
        read_private_configuration(&path, SOURCE_LABEL, 1024)
            .unwrap()
            .text,
        "valid-key=tenant"
    );
    write_private(&path, "valid-key=tenant\r\n");
    assert_eq!(
        read_private_configuration(&path, SOURCE_LABEL, 1024)
            .unwrap()
            .text,
        "valid-key=tenant"
    );
    write_private_bytes(&path, &[0xff]);
    assert!(read_private_configuration(&path, SOURCE_LABEL, 1024).is_err());
    write_private_bytes(&path, b"valid-key=tenant\0");
    assert!(read_private_configuration(&path, SOURCE_LABEL, 1024).is_err());
    write_private(&path, "valid-key=tenant\u{0085}");
    assert!(read_private_configuration(&path, SOURCE_LABEL, 1024).is_err());
    write_private_bytes(&path, b"");
    assert!(read_private_configuration(&path, SOURCE_LABEL, 1024).is_err());
    write_private_bytes(&path, b"1234567890123456");
    assert!(read_private_configuration(&path, SOURCE_LABEL, 16).is_ok());
    write_private_bytes(&path, b"12345678901234567");
    assert!(read_private_configuration(&path, SOURCE_LABEL, 16).is_err());

    #[cfg(unix)]
    {
        fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink("missing", &path).unwrap();
        assert!(read_private_configuration(&path, SOURCE_LABEL, 1024).is_err());
    }
}

#[test]
fn private_configuration_rejects_path_replacement_during_read() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("keys");
    let replacement = directory.path().join("replacement");
    write_private(&path, "valid-key=tenant");
    write_private(&replacement, "other-key=tenant");
    let result = read_private_configuration_with_open_hook(&path, SOURCE_LABEL, 1024, || {
        fs::rename(&replacement, &path).unwrap()
    });
    assert!(result.is_err());
}

#[test]
fn preparation_rejects_reload_intervals_outside_the_internal_contract() {
    for interval in [Duration::from_millis(249), Duration::from_millis(300_001)] {
        assert!(
            PreparedAuthorization::prepare(
                Some("valid-key=tenant".to_owned()),
                None,
                None,
                interval,
            )
            .is_err()
        );
    }
}

#[test]
fn preparation_rejects_missing_ambiguous_and_invalid_initial_sources() {
    let interval = Duration::from_secs(1);
    assert!(PreparedAuthorization::prepare(None, None, None, interval).is_err());

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("keys");
    write_private(&path, "invalid-key=tenant|unknown=value");
    assert!(PreparedAuthorization::prepare(None, Some(path.clone()), None, interval).is_err());
    assert!(
        PreparedAuthorization::prepare(
            Some("valid-key=tenant".to_owned()),
            Some(path),
            None,
            interval,
        )
        .is_err()
    );
}

#[test]
fn prepare_refuses_all_ambiguous_three_source_combinations_before_reading() {
    for mask in [0_u8, 3, 5, 6, 7] {
        assert!(
            PreparedAuthorization::prepare(
                (mask & 1 != 0).then(|| "test-key=tenant".to_owned()),
                (mask & 2 != 0).then(|| PathBuf::from("/missing-static-source")),
                (mask & 4 != 0).then(|| PathBuf::from("/missing-trust-source")),
                Duration::from_secs(1),
            )
            .is_err(),
            "source mask {mask}"
        );
    }
    let prepared = PreparedAuthorization::prepare(
        Some("test-key=tenant".to_owned()),
        None,
        None,
        Duration::from_secs(1),
    )
    .unwrap();
    assert!(!prepared.reload_enabled());
}

#[test]
fn json_private_reader_preserves_structured_text_and_rejects_unsafe_identity() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("trust.json");
    let json = "{\n\t\"value\": \"private-test-marker\"\r\n}\n";
    write_private(&path, json);
    let snapshot = read_private_json_configuration(&path, "trust", 1024).unwrap();
    assert_eq!(snapshot.text, json.strip_suffix('\n').unwrap());
    assert!(!format!("{snapshot:?}").contains("private-test-marker"));
    assert!(read_private_configuration(&path, "static", 1024).is_err());
    assert!(read_private_json_configuration(&path, "trust", 8).is_err());
    assert!(
        read_private_json_configuration(std::path::Path::new("relative"), "trust", 1024).is_err()
    );
    assert!(read_private_json_configuration(root.path(), "trust", 1024).is_err());

    for text in ["", "{\0}", "{\u{0085}}", "{\u{000b}}"] {
        write_private(&path, text);
        assert!(read_private_json_configuration(&path, "trust", 1024).is_err());
    }
    write_private_bytes(&path, &[0xff]);
    assert!(read_private_json_configuration(&path, "trust", 1024).is_err());
    write_private(&path, json);
    let replacement = root.path().join("replacement");
    write_private(&replacement, "{}");
    assert!(
        read_private_json_configuration_with_open_hook(&path, "trust", 1024, || fs::rename(
            &replacement,
            &path
        )
        .unwrap())
        .is_err()
    );
    #[cfg(unix)]
    {
        for mode in [0o400, 0o600, 0o640, 0o644, 0o700] {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(
                read_private_json_configuration(&path, "trust", 1024).is_ok(),
                matches!(mode, 0o400 | 0o600)
            );
        }
        fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink("missing", &path).unwrap();
        assert!(read_private_json_configuration(&path, "trust", 1024).is_err());
    }
}

#[path = "tests/signed.rs"]
mod signed;
