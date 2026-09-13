use super::*;

#[derive(Debug, Default)]
pub(crate) struct DeliveryState {
    pub outbox_cursors: HashMap<(String, String), OutboxCursor>,
    pub audits: Vec<AuditEvent>,
    pub outbox: Vec<OutboxEvent>,
}
