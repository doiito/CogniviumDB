use url::Url;

use crate::error::{OidcError, configuration, discovery};

const DISCOVERY_SUFFIX: &str = "/.well-known/openid-configuration";
const MAXIMUM_URL_BYTES: usize = 2_048;

pub(crate) fn issuer_url(value: &str) -> Result<(Url, Url), OidcError> {
    let issuer =
        secure_url(value, false).map_err(|()| configuration("OIDC issuer URL is invalid"))?;
    let prefix = value.trim_end_matches('/');
    let discovery_value = format!("{prefix}{DISCOVERY_SUFFIX}");
    let endpoint = secure_url(&discovery_value, false)
        .map_err(|()| configuration("OIDC Discovery URL is invalid"))?;
    Ok((issuer, endpoint))
}

pub(crate) fn configured_jwks_url(value: &str) -> Result<Url, OidcError> {
    secure_url(value, true).map_err(|()| configuration("configured JWKS URL is invalid"))
}

pub(crate) fn discovered_jwks_url(value: &str) -> Result<Url, OidcError> {
    secure_url(value, true).map_err(|()| discovery("Discovery JWKS URL is invalid"))
}

fn secure_url(value: &str, query_allowed: bool) -> Result<Url, ()> {
    if value.is_empty()
        || value.len() > MAXIMUM_URL_BYTES
        || !value.is_ascii()
        || value
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == b' ' || byte == b'\\')
    {
        return Err(());
    }
    let url = Url::parse(value).map_err(|_| ())?;
    if url.scheme() != "https"
        || url.cannot_be_a_base()
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || (!query_allowed && url.query().is_some())
        || url.path().contains("//")
    {
        return Err(());
    }
    let serialized = url.as_str();
    let canonical = serialized == value
        || (url.path() == "/"
            && url.query().is_none()
            && serialized.strip_suffix('/') == Some(value));
    if !canonical {
        return Err(());
    }
    Ok(url)
}

pub(crate) fn same_origin(left: &Url, right: &Url) -> bool {
    left.origin() == right.origin()
}
