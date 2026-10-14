#![forbid(unsafe_code)]

//! Bounded TLS 1.3 material, SPIFFE identity and workload policy primitives.

mod config;
mod error;
mod identity;
mod listener;
mod material;
mod policy;
mod snapshot;

pub use config::{
    BindingConfig, HandshakeLimits, MAXIMUM_CA_CERTIFICATES, MAXIMUM_CA_PEM_BYTES,
    MAXIMUM_CERTIFICATE_CHAIN, MAXIMUM_CERTIFICATE_PEM_BYTES, MAXIMUM_CONFIG_BYTES,
    MAXIMUM_CRL_PEM_BYTES, MAXIMUM_PRIVATE_KEY_PEM_BYTES, TransportTlsConfig, TransportTlsMode,
};
pub use error::{TlsError, TlsErrorKind};
pub use identity::{SpiffeId, TransportSession, extract_workload_identity};
pub use listener::{AcceptedTlsConnection, TlsIncoming};
pub use material::{TlsMaterial, build_server_config};
pub use policy::{TransportPolicy, TransportPolicyDenial};
pub use snapshot::{
    ReloadableTls, TransportMetricSnapshot, TransportSnapshot, TransportSnapshotLease,
};
