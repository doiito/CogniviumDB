use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cognivium_oidc_jwks::OidcMetricSink;
use cogniviumdb::api::SharedAuthorizer;

use crate::authorization_source;
use crate::oidc_authorization;

pub(super) struct PreparedAuthorization {
    inner: PreparedKind,
}

enum PreparedKind {
    Local(authorization_source::PreparedAuthorization),
    Oidc(Box<oidc_authorization::PreparedOidcAuthorization>),
}

impl PreparedAuthorization {
    pub(super) async fn prepare(
        specification: Option<String>,
        file: Option<PathBuf>,
        trust_file: Option<PathBuf>,
        oidc_file: Option<PathBuf>,
        reload_interval: Duration,
    ) -> Result<Self, Box<dyn Error>> {
        let local_count = usize::from(specification.is_some())
            + usize::from(file.is_some())
            + usize::from(trust_file.is_some());
        match (local_count, oidc_file) {
            (1, None) => Ok(Self {
                inner: PreparedKind::Local(authorization_source::PreparedAuthorization::prepare(
                    specification,
                    file,
                    trust_file,
                    reload_interval,
                )?),
            }),
            (0, Some(path)) => Ok(Self {
                inner: PreparedKind::Oidc(Box::new(
                    oidc_authorization::PreparedOidcAuthorization::prepare(path, reload_interval)
                        .await?,
                )),
            }),
            _ => Err("exactly one authorization source is required".into()),
        }
    }

    pub(super) fn authorizer(&self) -> SharedAuthorizer {
        match &self.inner {
            PreparedKind::Local(value) => value.authorizer(),
            PreparedKind::Oidc(value) => value.authorizer(),
        }
    }

    pub(super) fn legacy_owner_entries(&self) -> usize {
        match &self.inner {
            PreparedKind::Local(value) => value.legacy_owner_entries(),
            PreparedKind::Oidc(_) => 0,
        }
    }

    pub(super) fn policy_generation(&self) -> u64 {
        match &self.inner {
            PreparedKind::Local(value) => value.policy_generation(),
            PreparedKind::Oidc(value) => value.policy_generation(),
        }
    }

    pub(super) fn reload_enabled(&self) -> bool {
        match &self.inner {
            PreparedKind::Local(value) => value.reload_enabled(),
            PreparedKind::Oidc(_) => true,
        }
    }

    pub(super) fn oidc_startup(&self) -> Option<(usize, bool, Arc<OidcMetricSink>)> {
        match &self.inner {
            PreparedKind::Local(_) => None,
            PreparedKind::Oidc(value) => Some((
                value.issuer_count(),
                value.startup_from_cache(),
                value.metrics(),
            )),
        }
    }

    pub(super) fn spawn_reload(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        match &mut self.inner {
            PreparedKind::Local(value) => value.spawn_reload(),
            PreparedKind::Oidc(value) => value.spawn_reload(),
        }
    }
}
