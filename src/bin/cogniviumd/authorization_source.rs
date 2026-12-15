use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cogniviumdb::api::{AuthorizationProvider, ReloadableAuthorizer, SharedAuthorizer};
use tracing::{info, warn};

use crate::authorization_codec::{
    AuthorizationCodec, PreparedProvider, SignedTrustCodec, StaticKeyCodec,
};
use crate::secret_file::{PrivateFileIdentity, inspect_private_configuration};

const MIN_RELOAD_INTERVAL: Duration = Duration::from_millis(250);
const MAX_RELOAD_INTERVAL: Duration = Duration::from_secs(300);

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
        trust_file: Option<PathBuf>,
        reload_interval: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if !(MIN_RELOAD_INTERVAL..=MAX_RELOAD_INTERVAL).contains(&reload_interval) {
            return Err(
                "authorization reload interval must be between 250 ms and 300 seconds".into(),
            );
        }
        match (specification, file, trust_file) {
            (Some(specification), None, None) => {
                let provider = StaticKeyCodec.decode(&specification)?;
                let policy_generation = provider.authorizer.policy_generation();
                let prepared = Self {
                    authorizer: provider.authorizer,
                    legacy_owner_entries: provider.legacy_owner_entries,
                    policy_generation,
                    reload: None,
                };
                drop(specification);
                Ok(prepared)
            }
            (None, Some(path), None) => {
                Self::prepare_file(path, Arc::new(StaticKeyCodec), reload_interval)
            }
            (None, None, Some(path)) => Self::prepare_file(
                path,
                Arc::new(SignedTrustCodec::production()?),
                reload_interval,
            ),
            _ => Err("exactly one authorization source is required".into()),
        }
    }

    fn prepare_file(
        path: PathBuf,
        codec: Arc<dyn AuthorizationCodec>,
        reload_interval: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let snapshot = codec.read_private_source(&path)?;
        let digest = *blake3::hash(snapshot.text.as_bytes()).as_bytes();
        let provider = codec.decode(&snapshot.text)?;
        let legacy_owner_entries = provider.legacy_owner_entries;
        let policy_generation = provider.authorizer.policy_generation();
        let controller = Arc::new(ReloadableAuthorizer::new(provider.authorizer)?);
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
                    codec,
                },
                interval: reload_interval,
            }),
        })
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
                        provider,
                        identity,
                        content_digest,
                    })) => {
                        let legacy_owner_entries = provider.legacy_owner_entries;
                        match self.controller.activate(provider.authorizer) {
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
    codec: Arc<dyn AuthorizationCodec>,
}

enum PollResult {
    Unchanged,
    Equivalent {
        identity: PrivateFileIdentity,
    },
    Candidate {
        provider: PreparedProvider,
        identity: PrivateFileIdentity,
        content_digest: [u8; 32],
    },
}

fn poll_source(source: &SourceState, force_read: bool) -> Result<PollResult, ()> {
    let identity = inspect_private_configuration(
        &source.path,
        source.codec.label(),
        source.codec.maximum_bytes(),
    )
    .map_err(|_| ())?;
    if !force_read && identity == source.identity {
        return Ok(PollResult::Unchanged);
    }
    let snapshot = source
        .codec
        .read_private_source(&source.path)
        .map_err(|_| ())?;
    let content_digest = *blake3::hash(snapshot.text.as_bytes()).as_bytes();
    if content_digest == source.content_digest {
        return Ok(PollResult::Equivalent {
            identity: snapshot.identity,
        });
    }
    let provider = source.codec.decode(&snapshot.text).map_err(|_| ())?;
    Ok(PollResult::Candidate {
        provider,
        identity: snapshot.identity,
        content_digest,
    })
}

#[cfg(test)]
#[path = "authorization_source/tests.rs"]
mod tests;
