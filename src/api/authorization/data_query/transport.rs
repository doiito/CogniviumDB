use super::*;
use cognivium_transport_tls::{ReloadableTls, TransportDataIdentity, TransportSession};

/// Trusted server/embedding input; never deserialized from headers or a body.
pub struct DataQueryTransport {
    controller: Arc<ReloadableTls>,
    session: TransportSession,
}
impl DataQueryTransport {
    pub fn new(controller: Arc<ReloadableTls>, session: TransportSession) -> Self {
        Self {
            controller,
            session,
        }
    }
}
impl fmt::Debug for DataQueryTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DataQueryTransport([REDACTED])")
    }
}

pub(super) struct TransportWitness {
    transport: DataQueryTransport,
    receipt: TransportDataIdentity,
}
impl TransportWitness {
    pub(super) fn capture(transport: DataQueryTransport) -> crate::Result<Self> {
        let receipt = transport
            .controller
            .data_identity_receipt()
            .ok_or(Error::Forbidden)?;
        Ok(Self { transport, receipt })
    }
    pub(super) fn session(&self) -> &TransportSession {
        &self.transport.session
    }
    pub(super) fn digest(&self) -> &[u8; 32] {
        self.receipt.digest()
    }
    pub(super) fn receipt(&self) -> TransportDataIdentity {
        self.receipt
    }
    pub(super) fn expiry_ms(&self) -> crate::Result<Option<u64>> {
        self.receipt
            .expires_at_unix_seconds()
            .map(|n| n.checked_mul(1_000).ok_or(Error::Forbidden))
            .transpose()
    }
    pub(super) fn verify(
        &self,
        principal: &AuthorizedPrincipal,
        action: Action,
        deadline: Deadline,
    ) -> crate::Result<()> {
        check_deadline(deadline)?;
        if self.transport.controller.data_identity_receipt() != Some(self.receipt) {
            return Err(Error::Forbidden);
        }
        for required in [
            Some(action),
            (action != Action::ResourceRead).then_some(Action::ResourceRead),
        ]
        .into_iter()
        .flatten()
        {
            self.transport
                .controller
                .authorize(
                    Some(self.session()),
                    principal.tenant(),
                    principal.subject(),
                    required.as_str(),
                )
                .map_err(|_| Error::Forbidden)?;
        }
        if self.transport.controller.data_identity_receipt() != Some(self.receipt) {
            return Err(Error::Forbidden);
        }
        check_deadline(deadline)
    }
}
