use std::{fmt, net::SocketAddr, path::PathBuf, time::Duration};

use clap::Args;

use crate::tls_source::PreparedTls;

#[derive(Clone, Args)]
pub(super) struct TlsOptions {
    #[arg(long, env = "COGNIVIUM_TLS_CONFIG_FILE")]
    tls_config_file: Option<PathBuf>,
    #[arg(
        long,
        env = "COGNIVIUM_TLS_RELOAD_INTERVAL_MS",
        default_value_t = 1_000,
        value_parser = clap::value_parser!(u64).range(250..=300_000)
    )]
    tls_reload_interval_ms: u64,
}

impl fmt::Debug for TlsOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TlsOptions")
            .field(
                "tls_config_file",
                &self.tls_config_file.as_ref().map(|_| "[REDACTED]"),
            )
            .field("tls_reload_interval_ms", &self.tls_reload_interval_ms)
            .finish()
    }
}

impl TlsOptions {
    pub(super) fn prepare(
        self,
        listen: SocketAddr,
    ) -> Result<Option<PreparedTls>, Box<dyn std::error::Error>> {
        match self.tls_config_file {
            Some(path) => Ok(Some(PreparedTls::prepare(
                path,
                Duration::from_millis(self.tls_reload_interval_ms),
            )?)),
            None if listen.ip().is_loopback() => Ok(None),
            None => Err("non-loopback listeners require --tls-config-file".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plaintext_is_loopback_only_and_debug_redacts_configuration_path() {
        let loopback = TlsOptions {
            tls_config_file: None,
            tls_reload_interval_ms: 1_000,
        };
        assert!(
            loopback
                .prepare("127.0.0.1:8080".parse().unwrap())
                .unwrap()
                .is_none()
        );
        let public = TlsOptions {
            tls_config_file: None,
            tls_reload_interval_ms: 1_000,
        };
        assert!(public.prepare("0.0.0.0:8080".parse().unwrap()).is_err());

        let configured = TlsOptions {
            tls_config_file: Some(PathBuf::from("/run/secrets/hidden-tls.json")),
            tls_reload_interval_ms: 1_000,
        };
        assert!(!format!("{configured:?}").contains("hidden-tls"));
    }
}
