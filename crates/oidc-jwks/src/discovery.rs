use std::fmt;

use serde_json::Value;
use url::Url;

use crate::MAXIMUM_DISCOVERY_BYTES;
use crate::config::IssuerConfig;
use crate::endpoint::{discovered_jwks_url, same_origin};
use crate::error::{OidcError, discovery};

#[derive(Clone, PartialEq, Eq)]
pub struct DiscoveredJwks {
    uri: Url,
}

impl fmt::Debug for DiscoveredJwks {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DiscoveredJwks")
            .field("uri", &"[REDACTED]")
            .finish()
    }
}

impl DiscoveredJwks {
    #[must_use]
    pub const fn uri(&self) -> &Url {
        &self.uri
    }
}

pub fn validate_discovery(
    source: &[u8],
    policy: &IssuerConfig,
) -> Result<DiscoveredJwks, OidcError> {
    let value =
        cognivium_strict_json::parse_strict_json(source, MAXIMUM_DISCOVERY_BYTES, 16, 4_096)
            .map_err(|_| discovery("OIDC Discovery JSON is invalid"))?;
    let value = value
        .as_object()
        .filter(|value| value.len() <= 128)
        .ok_or_else(|| discovery("OIDC Discovery object boundary is invalid"))?;
    let issuer = bounded_string(value.get("issuer"), 512)
        .ok_or_else(|| discovery("OIDC Discovery issuer is invalid"))?;
    if issuer != policy.issuer() {
        return Err(discovery("OIDC Discovery issuer does not match policy"));
    }
    let jwks_uri = bounded_string(value.get("jwks_uri"), 2_048)
        .ok_or_else(|| discovery("OIDC Discovery JWKS URI is invalid"))?;
    let uri = discovered_jwks_url(jwks_uri)?;
    match (policy.expected_jwks_uri(), policy.expected_jwks_url()) {
        (Some(expected), Some(_)) if jwks_uri != expected => {
            return Err(discovery("OIDC Discovery JWKS URI does not match policy"));
        }
        (None, None) if uri.query().is_some() || !same_origin(policy.issuer_url(), &uri) => {
            return Err(discovery(
                "OIDC Discovery JWKS URI crosses its trusted origin",
            ));
        }
        (Some(_), Some(_)) | (None, None) => {}
        _ => return Err(discovery("OIDC JWKS policy is internally inconsistent")),
    }
    Ok(DiscoveredJwks { uri })
}

fn bounded_string(value: Option<&Value>, maximum: usize) -> Option<&str> {
    value.and_then(Value::as_str).filter(|value| {
        !value.is_empty()
            && value.len() <= maximum
            && value.trim() == *value
            && !value.chars().any(char::is_control)
    })
}
