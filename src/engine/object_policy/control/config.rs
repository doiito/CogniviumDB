use super::*;
use serde::Deserialize;

pub(super) const MAXIMUM_CONFIG_BYTES: usize = 1024 * 1024;
pub(super) const CONFIG_OWNER_BYTES: usize = 16 * MAXIMUM_CONFIG_BYTES + 64 * 1024;
pub(super) const DEFAULT_CANDIDATES: usize = 65_536;
pub(super) const DEFAULT_IO_BYTES: u64 = 256 * 1024 * 1024;
pub(super) const DEFAULT_TIMEOUT_MS: u64 = 30_000;

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(super) enum Mode {
    Publish,
    Observe,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    pub tenant: String,
    subject: String,
    identity_generation: u64,
    agent: Option<String>,
    purpose: Option<String>,
}
impl Entry {
    pub fn principal(&self, digest: [u8; 32], bootstrap: bool) -> Result<ObjectPolicyPrincipal> {
        let scope = ObjectPolicyRequestScope {
            agent: self.agent.as_deref(),
            purpose: self.purpose.as_deref(),
            workspace: None,
        };
        if bootstrap {
            ObjectPolicyPrincipal::bootstrap(
                &self.tenant,
                &self.subject,
                self.identity_generation,
                digest,
                scope,
            )
        } else {
            ObjectPolicyPrincipal::authenticated(
                &self.tenant,
                &self.subject,
                self.identity_generation,
                digest,
                scope,
            )
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Document {
    format: String,
    pub source: PathBuf,
    pub authority: String,
    pub mode: Mode,
    pub tenants: Vec<Entry>,
    #[serde(default = "interval")]
    pub refresh_interval_ms: u64,
    #[serde(default = "timeout")]
    pub work_timeout_ms: u64,
    #[serde(default = "candidates")]
    pub work_candidates: usize,
    #[serde(default = "io_bytes")]
    pub work_io_bytes: u64,
}
fn interval() -> u64 {
    1000
}
fn timeout() -> u64 {
    DEFAULT_TIMEOUT_MS
}
fn candidates() -> usize {
    DEFAULT_CANDIDATES
}
fn io_bytes() -> u64 {
    DEFAULT_IO_BYTES
}
impl Document {
    pub fn decode(bytes: &[u8], db: &impl host::SecurityAnchorHost) -> Result<(Self, [u8; 32])> {
        let mut value: Self = serde_json::from_slice(bytes).map_err(|_| invalid_config())?;
        if value.format != "cognivium.security-anchor-control.v1"
            || !value.source.is_absolute()
            || value.source.as_os_str().len() > 4096
            || !(250..=10_000).contains(&value.refresh_interval_ms)
            || !(1..=DEFAULT_TIMEOUT_MS).contains(&value.work_timeout_ms)
            || !(1..=DEFAULT_CANDIDATES).contains(&value.work_candidates)
            || !(1..=DEFAULT_IO_BYTES).contains(&value.work_io_bytes)
            || value.tenants.is_empty()
            || value.tenants.len() > MAXIMUM_TENANTS
            || (!db.anchor_resources().config.access_mode.writable() && value.mode == Mode::Publish)
        {
            return Err(invalid_config());
        }
        ObjectSecurityAnchorAuthority::trusted_host(&value.authority)?;
        let mut hash = blake3::Hasher::new();
        hash.update(b"cognivium.security-anchor.host-config.v1\0");
        hash.update(bytes);
        let digest = *hash.finalize().as_bytes();
        value.tenants.sort_by(|a, b| a.tenant.cmp(&b.tenant));
        if value
            .tenants
            .windows(2)
            .any(|pair| pair[0].tenant == pair[1].tenant)
        {
            return Err(invalid_config());
        }
        for entry in &value.tenants {
            entry.principal(digest, false)?;
        }
        Ok((value, digest))
    }
    pub fn work(&self) -> ResourceBudget {
        ResourceBudget::new(
            self.work_candidates,
            self.work_io_bytes,
            Deadline::after(Duration::from_millis(self.work_timeout_ms)),
        )
    }
    pub fn entry(&self, tenant: &str) -> Result<&Entry> {
        self.index(tenant).map(|index| &self.tenants[index])
    }
    pub fn index(&self, tenant: &str) -> Result<usize> {
        self.tenants
            .binary_search_by(|e| e.tenant.as_str().cmp(tenant))
            .map_err(|_| Error::Forbidden)
    }
}
pub(super) fn invalid_config() -> Error {
    Error::InvalidInput("private security anchor control configuration is invalid".into())
}
