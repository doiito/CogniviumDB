use super::*;
use crate::engine::delivery_log::DeliveryLog;

#[derive(Debug, Default)]
pub(crate) struct DeliveryState {
    pub outbox_cursors: HashMap<(String, String), OutboxCursor>,
    pub audits: DeliveryLog<AuditEvent>,
    pub outbox: DeliveryLog<OutboxEvent>,
}
