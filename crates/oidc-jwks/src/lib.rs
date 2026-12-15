#![forbid(unsafe_code)]

//! Bounded, provider-neutral OIDC Discovery and JWKS trust composition.
//!
//! Network transport and persistence are separate layers. This crate's first
//! layer validates local policy, binds Discovery metadata, and composes key
//! material through the existing signed-token verifier.

mod cache;
mod compose;
mod config;
mod discovery;
mod endpoint;
mod error;
mod fetch;
mod metrics;
mod refresh;
mod schedule;

#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;

pub use compose::{ComposedTrust, compose_trust};
pub use config::{AddressScope, IssuerConfig, NetworkConfig, OidcConfig, RefreshConfig};
pub use discovery::{DiscoveredJwks, validate_discovery};
pub use error::{OidcError, OidcErrorKind};
pub use fetch::{
    FetchFuture, FetchKind, FetchPayload, FetchRequest, FetchResponse, OidcFetch,
    ProductionOidcFetch,
};
pub use metrics::{InstrumentedOidcFetch, OidcMetricSink, OidcMetricSnapshot};
pub use refresh::{RefreshCoordinator, RefreshRound};
pub use schedule::{FreshnessWindow, RefreshBackoff};

pub const MAXIMUM_CONFIG_BYTES: usize = 1_048_576;
pub const MAXIMUM_CA_BYTES: usize = 1_048_576;
pub const MAXIMUM_DISCOVERY_BYTES: usize = 65_536;
pub const MAXIMUM_JWKS_BYTES: usize = 1_048_576;

#[cfg(test)]
mod tests;
pub use cache::{
    CachePublishPoint, CacheRecord, CacheStore, CacheTrustState, CachedIssuer, PreparedCacheRecord,
    StaleCacheTrust, prepare_cache_record,
};
