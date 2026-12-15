#![forbid(unsafe_code)]

//! Bounded TLS 1.3 material, SPIFFE identity and workload policy primitives.

mod admission;
mod config;
mod error;
mod governed_io;
mod identity;
mod listener;
mod material;
mod policy;
mod process_limit;
mod revocation;
mod snapshot;

#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;

pub use config::{
    BindingConfig, ConnectionLimits, HandshakeLimits, MAXIMUM_CA_CERTIFICATES,
    MAXIMUM_CA_PEM_BYTES, MAXIMUM_CERTIFICATE_CHAIN, MAXIMUM_CERTIFICATE_PEM_BYTES,
    MAXIMUM_CONFIG_BYTES, MAXIMUM_CRL_PEM_BYTES, MAXIMUM_PRIVATE_KEY_PEM_BYTES, TransportTlsConfig,
    TransportTlsMode,
};
pub use error::{TlsError, TlsErrorKind};
pub use governed_io::GovernedTlsConnection;
pub use identity::{SpiffeId, TransportSession, extract_workload_identity};
pub use listener::{AcceptedTlsConnection, TlsIncoming};
pub use material::{TlsMaterial, build_server_config};
pub use policy::{TransportPolicy, TransportPolicyDenial};
pub use snapshot::{
    ReloadableTls, TransportDataIdentity, TransportMetricSnapshot, TransportSnapshot,
    TransportSnapshotLease,
};
