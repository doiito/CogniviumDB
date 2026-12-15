use std::fmt;
use std::path::Path;
use std::sync::Arc;

use cognivium_auth_token::{SignatureAlgorithmRegistry, TrustSnapshot};
use cogniviumdb::api::{
    ApiKeys, SharedAuthorizer, SignedTokenMetricSink, SignedTokenOptions, SignedTokenProvider,
};

use crate::secret_file::{
    PrivateTextSnapshot, read_private_configuration, read_private_json_configuration,
};

pub(super) const STATIC_LABEL: &str = "API key configuration file";
pub(super) const MAX_STATIC_BYTES: u64 = 8 * 1024 * 1024;
const TRUST_LABEL: &str = "signed token trust configuration file";
const MAX_TRUST_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub(super) enum ConfigurationText {
    SingleRecord,
    Json,
}

pub(super) struct PreparedProvider {
    pub(super) authorizer: SharedAuthorizer,
    pub(super) legacy_owner_entries: usize,
}

pub(super) trait AuthorizationCodec: fmt::Debug + Send + Sync + 'static {
    fn label(&self) -> &'static str;
    fn maximum_bytes(&self) -> u64;
    fn text_policy(&self) -> ConfigurationText;
    fn decode(&self, text: &str) -> Result<PreparedProvider, Box<dyn std::error::Error>>;

    fn read_private_source(
        &self,
        path: &Path,
    ) -> Result<PrivateTextSnapshot, Box<dyn std::error::Error>> {
        match self.text_policy() {
            ConfigurationText::SingleRecord => Ok(read_private_configuration(
                path,
                self.label(),
                self.maximum_bytes(),
            )?),
            ConfigurationText::Json => Ok(read_private_json_configuration(
                path,
                self.label(),
                self.maximum_bytes(),
            )?),
        }
    }
}

#[derive(Debug)]
pub(super) struct StaticKeyCodec;

impl AuthorizationCodec for StaticKeyCodec {
    fn label(&self) -> &'static str {
        STATIC_LABEL
    }
    fn maximum_bytes(&self) -> u64 {
        MAX_STATIC_BYTES
    }
    fn text_policy(&self) -> ConfigurationText {
        ConfigurationText::SingleRecord
    }

    fn decode(&self, text: &str) -> Result<PreparedProvider, Box<dyn std::error::Error>> {
        let keys = ApiKeys::parse(text)?;
        Ok(PreparedProvider {
            authorizer: keys.authorizer(),
            legacy_owner_entries: keys.legacy_owner_entries(),
        })
    }
}

#[derive(Debug)]
pub(super) struct SignedTrustCodec {
    algorithms: SignatureAlgorithmRegistry,
    metric_sink: Arc<SignedTokenMetricSink>,
}

impl SignedTrustCodec {
    pub(super) fn production() -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            algorithms: SignatureAlgorithmRegistry::production()?,
            metric_sink: Arc::new(SignedTokenMetricSink::default()),
        })
    }
}

impl AuthorizationCodec for SignedTrustCodec {
    fn label(&self) -> &'static str {
        TRUST_LABEL
    }
    fn maximum_bytes(&self) -> u64 {
        MAX_TRUST_BYTES
    }
    fn text_policy(&self) -> ConfigurationText {
        ConfigurationText::Json
    }

    fn decode(&self, text: &str) -> Result<PreparedProvider, Box<dyn std::error::Error>> {
        let trust = TrustSnapshot::from_json(text.as_bytes(), &self.algorithms)?;
        let provider = SignedTokenProvider::with_metric_sink(
            trust,
            SignedTokenOptions::default(),
            self.metric_sink.clone(),
        )?;
        Ok(PreparedProvider {
            authorizer: provider.authorizer(),
            legacy_owner_entries: 0,
        })
    }
}
