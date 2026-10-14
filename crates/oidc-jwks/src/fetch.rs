use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::time::Duration;

use reqwest::header::{
    ACCEPT, ACCEPT_ENCODING, AGE, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE,
    ETAG, HeaderMap, IF_NONE_MATCH,
};
use reqwest::{StatusCode, Url};

use crate::cache::valid_etag;
use crate::config::{AddressScope, RefreshConfig};
use crate::error::{OidcError, network, protocol};
use crate::{MAXIMUM_DISCOVERY_BYTES, MAXIMUM_JWKS_BYTES};

const MAXIMUM_HEADER_BYTES: usize = 32 * 1024;
const MAXIMUM_HEADER_COUNT: usize = 64;
const MAXIMUM_HEADER_VALUE_BYTES: usize = 8 * 1024;
const MAXIMUM_CACHE_CONTROL_BYTES: usize = 4 * 1024;
const MAXIMUM_RESOLVED_ADDRESSES: usize = 16;
const MAXIMUM_CA_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchKind {
    Discovery,
    Jwks,
}

impl FetchKind {
    const fn maximum_body_bytes(self) -> usize {
        match self {
            Self::Discovery => MAXIMUM_DISCOVERY_BYTES,
            Self::Jwks => MAXIMUM_JWKS_BYTES,
        }
    }

    const fn accept(self) -> &'static str {
        match self {
            Self::Discovery => "application/json",
            Self::Jwks => "application/jwk-set+json, application/json",
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct FetchRequest {
    kind: FetchKind,
    uri: Url,
    etag: Option<String>,
}

impl fmt::Debug for FetchRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FetchRequest")
            .field("kind", &self.kind)
            .field("uri", &"[REDACTED]")
            .field("etag", &self.etag.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

impl FetchRequest {
    pub fn new(kind: FetchKind, uri: Url, etag: Option<String>) -> Result<Self, OidcError> {
        if uri.scheme() != "https"
            || uri.host_str().is_none()
            || !uri.username().is_empty()
            || uri.password().is_some()
            || uri.fragment().is_some()
            || etag.as_deref().is_some_and(|value| !valid_etag(value))
        {
            return Err(protocol("OIDC fetch request is invalid"));
        }
        Ok(Self { kind, uri, etag })
    }

    #[must_use]
    pub const fn kind(&self) -> FetchKind {
        self.kind
    }
    #[must_use]
    pub const fn uri(&self) -> &Url {
        &self.uri
    }
    #[must_use]
    pub fn etag(&self) -> Option<&str> {
        self.etag.as_deref()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum FetchPayload {
    Modified(Vec<u8>),
    NotModified,
}

impl fmt::Debug for FetchPayload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Modified(body) => formatter
                .debug_tuple("Modified")
                .field(&format_args!("{} bytes", body.len()))
                .finish(),
            Self::NotModified => formatter.write_str("NotModified"),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct FetchResponse {
    payload: FetchPayload,
    etag: Option<String>,
    revalidate_after: Duration,
}

impl fmt::Debug for FetchResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FetchResponse")
            .field("payload", &self.payload)
            .field("etag", &self.etag.as_ref().map(|_| "[REDACTED]"))
            .field("revalidate_after", &self.revalidate_after)
            .finish()
    }
}

impl FetchResponse {
    pub fn modified(
        kind: FetchKind,
        body: Vec<u8>,
        etag: Option<String>,
        revalidate_after: Duration,
    ) -> Result<Self, OidcError> {
        if body.is_empty()
            || body.len() > kind.maximum_body_bytes()
            || etag.as_deref().is_some_and(|value| !valid_etag(value))
        {
            return Err(protocol("OIDC modified response violates its boundary"));
        }
        Ok(Self {
            payload: FetchPayload::Modified(body),
            etag,
            revalidate_after,
        })
    }

    pub fn not_modified(
        etag: Option<String>,
        revalidate_after: Duration,
    ) -> Result<Self, OidcError> {
        if etag.as_deref().is_some_and(|value| !valid_etag(value)) {
            return Err(protocol("OIDC 304 response ETag is invalid"));
        }
        Ok(Self {
            payload: FetchPayload::NotModified,
            etag,
            revalidate_after,
        })
    }

    #[must_use]
    pub const fn payload(&self) -> &FetchPayload {
        &self.payload
    }
    #[must_use]
    pub fn etag(&self) -> Option<&str> {
        self.etag.as_deref()
    }
    #[must_use]
    pub const fn revalidate_after(&self) -> Duration {
        self.revalidate_after
    }
    #[must_use]
    pub fn into_parts(self) -> (FetchPayload, Option<String>, Duration) {
        (self.payload, self.etag, self.revalidate_after)
    }
}

pub type FetchFuture<'a> =
    Pin<Box<dyn Future<Output = Result<FetchResponse, OidcError>> + Send + 'a>>;

pub trait OidcFetch: fmt::Debug + Send + Sync + 'static {
    fn fetch(&self, request: FetchRequest) -> FetchFuture<'_>;
}

#[derive(Clone)]
pub struct ProductionOidcFetch {
    connect_timeout: Duration,
    request_timeout: Duration,
    address_scope: AddressScope,
    additional_roots: Vec<reqwest::Certificate>,
}

impl fmt::Debug for ProductionOidcFetch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProductionOidcFetch")
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("address_scope", &self.address_scope)
            .field("additional_root_count", &self.additional_roots.len())
            .finish()
    }
}

impl ProductionOidcFetch {
    pub fn new(
        refresh: &RefreshConfig,
        address_scope: AddressScope,
        additional_ca_pem: Option<&[u8]>,
    ) -> Result<Self, OidcError> {
        let additional_roots = match additional_ca_pem {
            None => Vec::new(),
            Some(bytes) if !bytes.is_empty() && bytes.len() <= MAXIMUM_CA_BYTES => {
                let certificates = reqwest::Certificate::from_pem_bundle(bytes)
                    .map_err(|_| network("OIDC additional CA bundle is invalid"))?;
                if certificates.is_empty() || certificates.len() > 64 {
                    return Err(network("OIDC additional CA bundle count is invalid"));
                }
                certificates
            }
            Some(_) => return Err(network("OIDC additional CA bundle violates its boundary")),
        };
        Ok(Self {
            connect_timeout: refresh.connect_timeout(),
            request_timeout: refresh.request_timeout(),
            address_scope,
            additional_roots,
        })
    }

    async fn fetch_bounded(&self, request: FetchRequest) -> Result<FetchResponse, OidcError> {
        tokio::time::timeout(self.request_timeout, self.fetch_once(request))
            .await
            .map_err(|_| network("OIDC fetch exceeded its total deadline"))?
    }

    async fn fetch_once(&self, request: FetchRequest) -> Result<FetchResponse, OidcError> {
        let host = request
            .uri
            .host_str()
            .ok_or_else(|| protocol("OIDC fetch URI has no host"))?;
        let port = request
            .uri
            .port_or_known_default()
            .ok_or_else(|| protocol("OIDC fetch URI has no effective port"))?;
        let addresses = self.resolve(host, port).await?;
        let mut builder = reqwest::Client::builder()
            .connect_timeout(self.connect_timeout)
            .timeout(self.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .https_only(true)
            .min_tls_version(reqwest::tls::Version::TLS_1_3)
            .no_proxy()
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .http2_max_header_list_size(MAXIMUM_HEADER_BYTES as u32)
            .pool_max_idle_per_host(0)
            .user_agent(concat!("cognivium-oidc-jwks/", env!("CARGO_PKG_VERSION")));
        if host.parse::<IpAddr>().is_err() {
            builder = builder.resolve_to_addrs(host, &addresses);
        }
        for certificate in &self.additional_roots {
            builder = builder.add_root_certificate(certificate.clone());
        }
        let client = builder
            .build()
            .map_err(|_| network("OIDC HTTPS client could not be constructed"))?;
        let mut outgoing = client
            .get(request.uri.clone())
            .header(ACCEPT, request.kind.accept())
            .header(ACCEPT_ENCODING, "identity")
            .header(CACHE_CONTROL, "no-cache");
        if let Some(etag) = request.etag() {
            outgoing = outgoing.header(IF_NONE_MATCH, etag);
        }
        let response = outgoing
            .send()
            .await
            .map_err(|_| network("OIDC HTTPS request failed"))?;
        decode_response(response, &request).await
    }

    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, OidcError> {
        let addresses = match host.parse::<IpAddr>() {
            Ok(address) => vec![SocketAddr::new(address, port)],
            Err(_) => {
                tokio::time::timeout(self.connect_timeout, tokio::net::lookup_host((host, port)))
                    .await
                    .map_err(|_| network("OIDC DNS resolution exceeded its deadline"))?
                    .map_err(|_| network("OIDC DNS resolution failed"))?
                    .collect::<Vec<_>>()
            }
        };
        let addresses = addresses.into_iter().collect::<BTreeSet<_>>();
        if addresses.is_empty() || addresses.len() > MAXIMUM_RESOLVED_ADDRESSES {
            return Err(network("OIDC DNS result count violates its boundary"));
        }
        if addresses
            .iter()
            .any(|address| !address_allowed(address.ip(), self.address_scope))
        {
            return Err(network("OIDC DNS result violates its address scope"));
        }
        Ok(addresses.into_iter().collect())
    }
}

impl OidcFetch for ProductionOidcFetch {
    fn fetch(&self, request: FetchRequest) -> FetchFuture<'_> {
        Box::pin(self.fetch_bounded(request))
    }
}

async fn decode_response(
    mut response: reqwest::Response,
    request: &FetchRequest,
) -> Result<FetchResponse, OidcError> {
    validate_header_budget(response.headers())?;
    validate_content_encoding(response.headers())?;
    let cache = cache_policy(response.headers())?;
    if cache.no_store {
        return Err(protocol("OIDC response prohibits required durable caching"));
    }
    let response_etag = parse_etag(response.headers())?;
    let etag = if response.status() == StatusCode::NOT_MODIFIED {
        response_etag.clone().or_else(|| request.etag.clone())
    } else {
        response_etag.clone()
    };
    let revalidate_after = if cache.no_cache {
        Duration::ZERO
    } else {
        Duration::from_secs(
            cache
                .max_age_seconds
                .unwrap_or(0)
                .saturating_sub(cache.age_seconds),
        )
    };
    match response.status() {
        StatusCode::OK => {
            validate_content_type(response.headers(), request.kind)?;
            validate_content_length(response.headers(), request.kind.maximum_body_bytes())?;
            let body = read_bounded(&mut response, request.kind.maximum_body_bytes()).await?;
            if body.is_empty() {
                return Err(protocol("OIDC response body is empty"));
            }
            FetchResponse::modified(request.kind, body, response_etag, revalidate_after)
        }
        StatusCode::NOT_MODIFIED if request.etag.is_some() => {
            validate_content_length(response.headers(), 0)?;
            if !read_bounded(&mut response, 0).await?.is_empty() {
                return Err(protocol("OIDC 304 response contains a body"));
            }
            FetchResponse::not_modified(etag, revalidate_after)
        }
        _ => Err(protocol("OIDC response status is not accepted")),
    }
}

async fn read_bounded(
    response: &mut reqwest::Response,
    maximum: usize,
) -> Result<Vec<u8>, OidcError> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| network("OIDC response body read failed"))?
    {
        let next = body
            .len()
            .checked_add(chunk.len())
            .ok_or_else(|| protocol("OIDC response body size overflow"))?;
        if next > maximum {
            return Err(protocol("OIDC response body exceeds its boundary"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn validate_header_budget(headers: &HeaderMap) -> Result<(), OidcError> {
    if headers.len() > MAXIMUM_HEADER_COUNT {
        return Err(protocol("OIDC response header count exceeds its boundary"));
    }
    let total = headers.iter().try_fold(0_usize, |total, (name, value)| {
        if value.as_bytes().len() > MAXIMUM_HEADER_VALUE_BYTES {
            return None;
        }
        total
            .checked_add(name.as_str().len())
            .and_then(|total| total.checked_add(value.as_bytes().len()))
    });
    if total.is_none_or(|total| total > MAXIMUM_HEADER_BYTES) {
        return Err(protocol("OIDC response headers exceed their byte boundary"));
    }
    Ok(())
}

fn validate_content_encoding(headers: &HeaderMap) -> Result<(), OidcError> {
    let values = headers.get_all(CONTENT_ENCODING).iter().collect::<Vec<_>>();
    if values.len() > 1 {
        return Err(protocol("OIDC response content encoding is ambiguous"));
    }
    if let Some(value) = values.first()
        && !value
            .to_str()
            .is_ok_and(|value| value.eq_ignore_ascii_case("identity"))
    {
        return Err(protocol("OIDC response content encoding is not identity"));
    }
    Ok(())
}

fn validate_content_type(headers: &HeaderMap, kind: FetchKind) -> Result<(), OidcError> {
    let values = headers.get_all(CONTENT_TYPE).iter().collect::<Vec<_>>();
    if values.len() != 1 {
        return Err(protocol(
            "OIDC response content type is missing or ambiguous",
        ));
    }
    let media_type = values[0]
        .to_str()
        .ok()
        .and_then(|value| value.split(';').next())
        .map(str::trim)
        .unwrap_or("");
    let accepted = media_type.eq_ignore_ascii_case("application/json")
        || (kind == FetchKind::Jwks && media_type.eq_ignore_ascii_case("application/jwk-set+json"));
    if !accepted {
        return Err(protocol("OIDC response content type is not accepted"));
    }
    Ok(())
}

fn validate_content_length(headers: &HeaderMap, maximum: usize) -> Result<(), OidcError> {
    let values = headers.get_all(CONTENT_LENGTH).iter().collect::<Vec<_>>();
    if values.len() > 1 {
        return Err(protocol("OIDC response content length is ambiguous"));
    }
    if let Some(value) = values.first() {
        let length = value
            .to_str()
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(|| protocol("OIDC response content length is invalid"))?;
        if length > maximum as u64 {
            return Err(protocol(
                "OIDC response content length exceeds its boundary",
            ));
        }
    }
    Ok(())
}

fn parse_etag(headers: &HeaderMap) -> Result<Option<String>, OidcError> {
    let values = headers.get_all(ETAG).iter().collect::<Vec<_>>();
    if values.len() > 1 {
        return Err(protocol("OIDC response ETag is ambiguous"));
    }
    values
        .first()
        .map(|value| {
            let value = value
                .to_str()
                .map_err(|_| protocol("OIDC response ETag is invalid"))?;
            if !valid_etag(value) {
                return Err(protocol("OIDC response ETag violates its boundary"));
            }
            Ok(value.to_owned())
        })
        .transpose()
}

#[derive(Debug, Default)]
struct CachePolicy {
    no_cache: bool,
    no_store: bool,
    max_age_seconds: Option<u64>,
    age_seconds: u64,
}

fn cache_policy(headers: &HeaderMap) -> Result<CachePolicy, OidcError> {
    let mut output = CachePolicy::default();
    let mut total = 0_usize;
    for value in headers.get_all(CACHE_CONTROL) {
        let value = value
            .to_str()
            .map_err(|_| protocol("OIDC Cache-Control is invalid"))?;
        total = total
            .checked_add(value.len())
            .ok_or_else(|| protocol("OIDC Cache-Control size overflow"))?;
        if total > MAXIMUM_CACHE_CONTROL_BYTES {
            return Err(protocol("OIDC Cache-Control exceeds its boundary"));
        }
        for directive in value.split(',').map(str::trim) {
            if directive.is_empty() {
                return Err(protocol("OIDC Cache-Control contains an empty directive"));
            }
            let (name, argument) = directive
                .split_once('=')
                .map_or((directive, None), |(name, value)| {
                    (name.trim(), Some(value.trim()))
                });
            if !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                return Err(protocol("OIDC Cache-Control directive is invalid"));
            }
            if name.eq_ignore_ascii_case("no-cache") && argument.is_none() {
                output.no_cache = true;
            } else if name.eq_ignore_ascii_case("no-store") && argument.is_none() {
                output.no_store = true;
            } else if name.eq_ignore_ascii_case("max-age") {
                let seconds = argument
                    .and_then(|value| value.parse::<u64>().ok())
                    .ok_or_else(|| protocol("OIDC Cache-Control max-age is invalid"))?;
                if output.max_age_seconds.replace(seconds).is_some() {
                    return Err(protocol("OIDC Cache-Control max-age is duplicated"));
                }
            }
        }
    }
    let age = headers.get_all(AGE).iter().collect::<Vec<_>>();
    if age.len() > 1 {
        return Err(protocol("OIDC response Age is ambiguous"));
    }
    if let Some(value) = age.first() {
        output.age_seconds = value
            .to_str()
            .ok()
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| protocol("OIDC response Age is invalid"))?;
    }
    Ok(output)
}

fn address_allowed(address: IpAddr, scope: AddressScope) -> bool {
    match address {
        IpAddr::V4(address) => ipv4_allowed(address, scope),
        IpAddr::V6(address) => {
            if let Some(mapped) = address.to_ipv4_mapped() {
                ipv4_allowed(mapped, scope)
            } else {
                ipv6_allowed(address, scope)
            }
        }
    }
}

fn ipv4_allowed(address: Ipv4Addr, scope: AddressScope) -> bool {
    let [a, b, c, _] = address.octets();
    let always_rejected = a == 0
        || a >= 224
        || (a == 192 && b == 0 && c == 2)
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || (a == 198 && (b == 18 || b == 19));
    if always_rejected {
        return false;
    }
    let private = a == 10
        || a == 127
        || (a == 100 && (64..=127).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 168)
        || (a == 192 && b == 0);
    scope == AddressScope::Private || !private
}

fn ipv6_allowed(address: Ipv6Addr, scope: AddressScope) -> bool {
    let segments = address.segments();
    if address.is_unspecified()
        || address.is_multicast()
        || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        || (segments[0] == 0x2001 && segments[1] == 0x0002)
        || (segments[0] == 0x0100 && segments[1..].iter().all(|segment| *segment == 0))
    {
        return false;
    }
    let private = address.is_loopback()
        || segments[0] & 0xfe00 == 0xfc00
        || segments[0] & 0xffc0 == 0xfe80
        || segments[0] & 0xffc0 == 0xfec0;
    scope == AddressScope::Private || !private
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    #[test]
    fn public_address_scope_rejects_non_global_and_mapped_bypasses() {
        for value in [
            "0.1.2.3",
            "10.1.2.3",
            "100.64.0.1",
            "127.0.0.1",
            "169.254.1.1",
            "172.16.0.1",
            "192.168.0.1",
            "192.0.2.1",
            "198.18.0.1",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "240.0.0.1",
            "::",
            "::1",
            "fc00::1",
            "fe80::1",
            "fec0::1",
            "ff00::1",
            "2001:db8::1",
            "::ffff:127.0.0.1",
            "::ffff:192.168.0.1",
        ] {
            assert!(
                !address_allowed(value.parse().unwrap(), AddressScope::Public),
                "{value}"
            );
        }
        for value in ["1.1.1.1", "8.8.8.8", "2001:4860:4860::8888"] {
            assert!(
                address_allowed(value.parse().unwrap(), AddressScope::Public),
                "{value}"
            );
        }
    }

    #[test]
    fn private_scope_allows_explicit_private_but_not_reserved_addresses() {
        for value in ["127.0.0.1", "10.0.0.1", "192.168.0.1", "::1", "fd00::1"] {
            assert!(
                address_allowed(value.parse().unwrap(), AddressScope::Private),
                "{value}"
            );
        }
        for value in [
            "0.0.0.0",
            "224.0.0.1",
            "192.0.2.1",
            "::",
            "ff00::1",
            "2001:db8::1",
        ] {
            assert!(
                !address_allowed(value.parse().unwrap(), AddressScope::Private),
                "{value}"
            );
        }
    }

    #[test]
    fn requests_and_responses_redact_network_identifiers() {
        let request = FetchRequest::new(
            FetchKind::Discovery,
            Url::parse("https://identity.example/.well-known/openid-configuration").unwrap(),
            Some(r#""secret-validator""#.into()),
        )
        .unwrap();
        let rendered = format!("{request:?}");
        assert!(!rendered.contains("identity.example"));
        assert!(!rendered.contains("secret-validator"));
        let response = FetchResponse::modified(
            FetchKind::Discovery,
            b"private-body".to_vec(),
            Some(r#""private-etag""#.into()),
            Duration::from_secs(30),
        )
        .unwrap();
        let rendered = format!("{response:?}");
        assert!(!rendered.contains("private-body"));
        assert!(!rendered.contains("private-etag"));
    }

    #[test]
    fn response_header_contract_is_strict_and_cache_age_is_subtracted() {
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("12"));
        headers.insert(ETAG, HeaderValue::from_static(r#""version-one""#));
        headers.insert(
            CACHE_CONTROL,
            HeaderValue::from_static("public, max-age=300"),
        );
        headers.insert(AGE, HeaderValue::from_static("40"));
        validate_header_budget(&headers).unwrap();
        validate_content_type(&headers, FetchKind::Discovery).unwrap();
        validate_content_length(&headers, 12).unwrap();
        assert_eq!(
            parse_etag(&headers).unwrap().as_deref(),
            Some(r#""version-one""#)
        );
        let policy = cache_policy(&headers).unwrap();
        assert_eq!(policy.max_age_seconds, Some(300));
        assert_eq!(policy.age_seconds, 40);

        headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        assert!(validate_content_encoding(&headers).is_err());
        headers.remove(CONTENT_ENCODING);
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/html"));
        assert!(validate_content_type(&headers, FetchKind::Discovery).is_err());
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("13"));
        assert!(validate_content_length(&headers, 12).is_err());
    }

    #[test]
    fn ambiguous_or_unsafe_cache_validators_are_rejected() {
        let mut headers = HeaderMap::new();
        headers.append(CACHE_CONTROL, HeaderValue::from_static("max-age=30"));
        headers.append(CACHE_CONTROL, HeaderValue::from_static("max-age=40"));
        assert!(cache_policy(&headers).is_err());
        headers.clear();
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        assert!(cache_policy(&headers).unwrap().no_store);
        headers.clear();
        headers.insert(ETAG, HeaderValue::from_static("not-quoted"));
        assert!(parse_etag(&headers).is_err());
        headers.clear();
        headers.append(ETAG, HeaderValue::from_static(r#""one""#));
        headers.append(ETAG, HeaderValue::from_static(r#""two""#));
        assert!(parse_etag(&headers).is_err());
    }
}
