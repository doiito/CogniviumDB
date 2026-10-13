use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cogniviumdb::api::{ApiKeys, AuthorizationProvider, ReloadableAuthorizer, SharedAuthorizer};
use tracing::{info, warn};

use crate::secret_file::{
    PrivateFileIdentity, inspect_private_configuration, read_private_configuration,
};

const MAX_CONFIGURATION_BYTES: u64 = 8 * 1024 * 1024;
const MIN_RELOAD_INTERVAL: Duration = Duration::from_millis(250);
const MAX_RELOAD_INTERVAL: Duration = Duration::from_secs(300);
const SOURCE_LABEL: &str = "API key configuration file";

pub(super) struct PreparedAuthorization {
    authorizer: SharedAuthorizer,
    legacy_owner_entries: usize,
    policy_generation: u64,
    reload: Option<ReloadPlan>,
}

impl PreparedAuthorization {
    pub(super) fn prepare(
        specification: Option<String>,
        file: Option<PathBuf>,
        reload_interval: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if !(MIN_RELOAD_INTERVAL..=MAX_RELOAD_INTERVAL).contains(&reload_interval) {
            return Err("API key reload interval must be between 250 ms and 300 seconds".into());
        }
        match (specification, file) {
            (Some(specification), None) => {
                let keys = ApiKeys::parse(&specification)?;
                let prepared = Self {
                    authorizer: keys.authorizer(),
                    legacy_owner_entries: keys.legacy_owner_entries(),
                    policy_generation: keys.policy_generation(),
                    reload: None,
                };
                drop(specification);
                Ok(prepared)
            }
            (None, Some(path)) => {
                let snapshot =
                    read_private_configuration(&path, SOURCE_LABEL, MAX_CONFIGURATION_BYTES)?;
                let digest = *blake3::hash(snapshot.text.as_bytes()).as_bytes();
                let keys = ApiKeys::parse(&snapshot.text)?;
                let legacy_owner_entries = keys.legacy_owner_entries();
                let policy_generation = keys.policy_generation();
                let controller = Arc::new(ReloadableAuthorizer::new(keys.authorizer())?);
                drop(snapshot.text);
                Ok(Self {
                    authorizer: controller.clone(),
                    legacy_owner_entries,
                    policy_generation,
                    reload: Some(ReloadPlan {
                        controller,
                        source: SourceState {
                            path,
                            identity: snapshot.identity,
                            content_digest: digest,
                        },
                        interval: reload_interval,
                    }),
                })
            }
            _ => Err("exactly one API key source is required".into()),
        }
    }

    pub(super) fn authorizer(&self) -> SharedAuthorizer {
        self.authorizer.clone()
    }

    pub(super) fn legacy_owner_entries(&self) -> usize {
        self.legacy_owner_entries
    }

    pub(super) fn policy_generation(&self) -> u64 {
        self.policy_generation
    }

    pub(super) fn reload_enabled(&self) -> bool {
        self.reload.is_some()
    }

    pub(super) fn spawn_reload(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        self.reload.take().map(ReloadPlan::spawn)
    }
}

struct ReloadPlan {
    controller: Arc<ReloadableAuthorizer>,
    source: SourceState,
    interval: Duration,
}

impl ReloadPlan {
    fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut source = self.source;
            loop {
                tokio::time::sleep(self.interval).await;
                let prior = source.clone();
                let force_read = !self.controller.is_available();
                match tokio::task::spawn_blocking(move || poll_source(&prior, force_read)).await {
                    Ok(Ok(PollResult::Unchanged)) => {}
                    Ok(Ok(PollResult::Equivalent { identity })) => {
                        source.identity = identity;
                        if self.controller.recover_same_snapshot() {
                            info!(
                                policy_generation = self.controller.policy_generation(),
                                "authorization configuration availability recovered"
                            );
                        }
                    }
                    Ok(Ok(PollResult::Candidate {
                        keys,
                        identity,
                        content_digest,
                    })) => {
                        let legacy_owner_entries = keys.legacy_owner_entries();
                        match self.controller.activate(keys.authorizer()) {
                            Ok((previous_generation, policy_generation)) => {
                                source.identity = identity;
                                source.content_digest = content_digest;
                                if legacy_owner_entries > 0 {
                                    warn!(
                                        legacy_owner_entries,
                                        policy_generation,
                                        "reloaded legacy API key entries grant owner compatibility capabilities"
                                    );
                                }
                                info!(
                                    previous_generation,
                                    policy_generation, "authorization configuration reloaded"
                                );
                            }
                            Err(_) => reject(&self.controller, "generation_not_monotonic"),
                        }
                    }
                    Ok(Err(_)) => reject(&self.controller, "source_invalid"),
                    Err(_) => reject(&self.controller, "reload_task_failed"),
                }
            }
        })
    }
}

fn reject(controller: &ReloadableAuthorizer, reason: &'static str) {
    if controller.mark_unavailable() {
        warn!(
            reason,
            policy_generation = controller.policy_generation(),
            "authorization configuration reload failed closed"
        );
    }
}

#[derive(Clone)]
struct SourceState {
    path: PathBuf,
    identity: PrivateFileIdentity,
    content_digest: [u8; 32],
}

enum PollResult {
    Unchanged,
    Equivalent {
        identity: PrivateFileIdentity,
    },
    Candidate {
        keys: ApiKeys,
        identity: PrivateFileIdentity,
        content_digest: [u8; 32],
    },
}

fn poll_source(source: &SourceState, force_read: bool) -> Result<PollResult, ()> {
    let identity =
        inspect_private_configuration(&source.path, SOURCE_LABEL, MAX_CONFIGURATION_BYTES)
            .map_err(|_| ())?;
    if !force_read && identity == source.identity {
        return Ok(PollResult::Unchanged);
    }
    let snapshot = read_private_configuration(&source.path, SOURCE_LABEL, MAX_CONFIGURATION_BYTES)
        .map_err(|_| ())?;
    let content_digest = *blake3::hash(snapshot.text.as_bytes()).as_bytes();
    if content_digest == source.content_digest {
        return Ok(PollResult::Equivalent {
            identity: snapshot.identity,
        });
    }
    let keys = ApiKeys::parse(&snapshot.text).map_err(|_| ())?;
    Ok(PollResult::Candidate {
        keys,
        identity: snapshot.identity,
        content_digest,
    })
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::ffi::OsString;
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::ffi::OsStringExt;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use cogniviumdb::api::{Action, AuthorizationProvider, RequestSecurityContext};

    use super::*;
    use crate::secret_file::read_private_configuration_with_open_hook;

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
        let initial =
            read_private_configuration(&path, SOURCE_LABEL, MAX_CONFIGURATION_BYTES).unwrap();
        let state = SourceState {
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
        let PollResult::Candidate { keys, .. } = poll_source(&state, false).unwrap() else {
            panic!("new content was not parsed as a candidate")
        };
        assert_eq!(keys.policy_generation(), 5);
        assert!(keys.authorize(b"new-key1", &context(), 1).is_ok());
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
                    interval,
                )
                .is_err()
            );
        }
    }

    #[test]
    fn preparation_rejects_missing_ambiguous_and_invalid_initial_sources() {
        let interval = Duration::from_secs(1);
        assert!(PreparedAuthorization::prepare(None, None, interval).is_err());

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("keys");
        write_private(&path, "invalid-key=tenant|unknown=value");
        assert!(PreparedAuthorization::prepare(None, Some(path.clone()), interval).is_err());
        assert!(
            PreparedAuthorization::prepare(
                Some("valid-key=tenant".to_owned()),
                Some(path),
                interval,
            )
            .is_err()
        );
    }
}
