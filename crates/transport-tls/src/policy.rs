use std::collections::BTreeMap;

use crate::{BindingConfig, SpiffeId, TransportSession, TransportTlsConfig, TransportTlsMode};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportPolicyDenial {
    Unavailable,
    StaleSession,
    IdentityDenied,
    TenantDenied,
    SubjectDenied,
    ActionDenied,
}

#[derive(Debug, Clone)]
pub struct TransportPolicy {
    generation: u64,
    mode: TransportTlsMode,
    bindings: BTreeMap<SpiffeId, BindingConfig>,
}

impl TransportPolicy {
    #[must_use]
    pub fn from_config(config: &TransportTlsConfig) -> Self {
        Self {
            generation: config.generation(),
            mode: config.mode(),
            bindings: config.bindings().clone(),
        }
    }

    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    pub fn authorize(
        &self,
        available: bool,
        session: Option<&TransportSession>,
        tenant: &str,
        subject: &str,
        action: &str,
    ) -> Result<(), TransportPolicyDenial> {
        if !available {
            return Err(TransportPolicyDenial::Unavailable);
        }
        let session = session.ok_or(TransportPolicyDenial::IdentityDenied)?;
        if session.generation() != self.generation {
            return Err(TransportPolicyDenial::StaleSession);
        }
        match self.mode {
            TransportTlsMode::Server => Ok(()),
            TransportTlsMode::MutualSpiffe => {
                let identity = session
                    .identity()
                    .ok_or(TransportPolicyDenial::IdentityDenied)?;
                let binding = self
                    .bindings
                    .get(identity)
                    .ok_or(TransportPolicyDenial::IdentityDenied)?;
                if !binding.tenants().contains(tenant) {
                    return Err(TransportPolicyDenial::TenantDenied);
                }
                if !binding.subjects().is_empty() && !binding.subjects().contains(subject) {
                    return Err(TransportPolicyDenial::SubjectDenied);
                }
                if !binding.actions().is_empty() && !binding.actions().contains(action) {
                    return Err(TransportPolicyDenial::ActionDenied);
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rcgen::{CertificateParams, Ia5String, KeyPair, SanType};

    use super::*;
    use crate::{TransportTlsConfig, extract_workload_identity};

    fn fixture() -> (TransportPolicy, TransportSession) {
        let json = br#"{
            "format":"cognivium.transport-tls.v1",
            "generation":4,
            "mode":"mutual-spiffe",
            "certificateChainFile":"/run/tls/server.pem",
            "privateKeyFile":"/run/tls/server.key",
            "clientCaFile":"/run/tls/ca.pem",
            "trustDomains":["example.org"],
            "bindings":[{
                "identity":"spiffe://example.org/agents/a",
                "tenants":["tenant-a"],
                "subjects":["subject-a"],
                "actions":["knowledge.read"]
            }]
        }"#;
        let config =
            TransportTlsConfig::from_json(json, |value| value == "knowledge.read").unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.subject_alt_names = vec![SanType::URI(
            Ia5String::try_from("spiffe://example.org/agents/a".to_owned()).unwrap(),
        )];
        let key = KeyPair::generate().unwrap();
        let der = params.self_signed(&key).unwrap().der().to_vec();
        let domains: BTreeSet<_> = ["example.org".to_owned()].into_iter().collect();
        let session = extract_workload_identity(&der, 4, &domains).unwrap();
        (TransportPolicy::from_config(&config), session)
    }

    #[test]
    fn policy_is_an_intersection_and_generation_gate() {
        let (policy, session) = fixture();
        assert!(
            policy
                .authorize(
                    true,
                    Some(&session),
                    "tenant-a",
                    "subject-a",
                    "knowledge.read"
                )
                .is_ok()
        );
        assert_eq!(
            policy.authorize(
                true,
                Some(&session),
                "tenant-b",
                "subject-a",
                "knowledge.read"
            ),
            Err(TransportPolicyDenial::TenantDenied)
        );
        assert_eq!(
            policy.authorize(
                true,
                Some(&session),
                "tenant-a",
                "subject-b",
                "knowledge.read"
            ),
            Err(TransportPolicyDenial::SubjectDenied)
        );
        assert_eq!(
            policy.authorize(
                true,
                Some(&session),
                "tenant-a",
                "subject-a",
                "knowledge.write"
            ),
            Err(TransportPolicyDenial::ActionDenied)
        );
        assert_eq!(
            policy.authorize(
                false,
                Some(&session),
                "tenant-a",
                "subject-a",
                "knowledge.read"
            ),
            Err(TransportPolicyDenial::Unavailable)
        );
        assert_eq!(
            policy.authorize(true, None, "tenant-a", "subject-a", "knowledge.read"),
            Err(TransportPolicyDenial::IdentityDenied)
        );
        let stale = TransportSession::server_authenticated(3);
        assert_eq!(
            policy.authorize(
                true,
                Some(&stale),
                "tenant-a",
                "subject-a",
                "knowledge.read"
            ),
            Err(TransportPolicyDenial::StaleSession)
        );
    }
}
