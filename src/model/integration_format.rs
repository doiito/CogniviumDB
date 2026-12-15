use super::{IntegrationOperation, IntegrationRecord};

/// The encrypted selector must survive an authenticated minimum-reader check,
/// including when an unauthenticated root marker was rolled back.
pub(crate) const ENCRYPTED_RETENTION_RECORD_FORMAT: u16 = 15;

impl IntegrationOperation {
    /// A wire-format requirement, never permission to write an encrypted root.
    pub(crate) fn requires_encrypted_retention_record_format(&self) -> bool {
        match self {
            Self::RegisterRetentionGeneration { generation }
            | Self::PublishRetentionGeneration { generation } => generation
                .artifact
                .as_ref()
                .is_some_and(|binding| binding.encryption.is_some()),
            _ => false,
        }
    }
}

impl IntegrationRecord {
    pub(crate) fn supported_format_pair(&self) -> bool {
        if self.operation.requires_encrypted_retention_record_format() {
            return self.format_version == ENCRYPTED_RETENTION_RECORD_FORMAT;
        }
        if self.format_version == ENCRYPTED_RETENTION_RECORD_FORMAT {
            return false;
        }
        let event_hook = self.outbox.as_ref().and_then(|outbox| outbox.hook.as_ref());
        match (&self.operation, self.format_version) {
            (IntegrationOperation::RotateHookTrust { .. }, 14) => {
                self.request_digest.is_some()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && self
                        .outbox
                        .as_ref()
                        .is_some_and(|outbox| outbox.hook.is_none())
            }
            (IntegrationOperation::RotateHookTrust { .. }, _) | (_, 14) => false,
            (IntegrationOperation::UpsertSemanticDocument { .. }, 1) => {
                self.request_digest.is_none()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_none()
            }
            (IntegrationOperation::UpsertSemanticDocument { .. }, 13) => {
                self.request_digest.is_none()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_some()
            }
            (IntegrationOperation::UpsertSemanticDocument { .. }, _) | (_, 13) => false,
            (
                IntegrationOperation::RegisterProvenance { .. }
                | IntegrationOperation::RecordExecution { .. },
                1,
            ) => {
                self.request_digest.is_some()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_none()
            }
            (
                IntegrationOperation::RegisterProvenance { .. }
                | IntegrationOperation::RecordExecution { .. },
                12,
            ) => {
                self.request_digest.is_some()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_some()
            }
            (
                IntegrationOperation::RegisterProvenance { .. }
                | IntegrationOperation::RecordExecution { .. },
                _,
            )
            | (_, 12) => false,
            (IntegrationOperation::AdjudicateMemoryFeedback { .. }, 1) => {
                self.request_digest.is_some()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_none()
            }
            (IntegrationOperation::AdjudicateMemoryFeedback { .. }, 11) => {
                self.request_digest.is_some()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_some()
            }
            (IntegrationOperation::AdjudicateMemoryFeedback { .. }, _) | (_, 11) => false,
            (IntegrationOperation::RecordMemoryFeedback { .. }, 1) => {
                self.request_digest.is_none()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_none()
            }
            (IntegrationOperation::RecordMemoryFeedback { .. }, 10) => {
                self.request_digest.is_none()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_some()
            }
            (IntegrationOperation::RecordMemoryFeedback { .. }, _) | (_, 10) => false,
            (IntegrationOperation::ConsolidateMemory { .. }, 1) => {
                self.request_digest.is_none()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_none()
            }
            (IntegrationOperation::ConsolidateMemory { .. }, 9) => {
                self.request_digest.is_none()
                    && self.hook_stamp.is_none()
                    && self.audit.hook.is_none()
                    && event_hook.is_some()
            }
            (IntegrationOperation::ConsolidateMemory { .. }, _) | (_, 9) => false,
            (
                IntegrationOperation::UpsertMemory { .. }
                | IntegrationOperation::DeleteMemory { .. },
                1,
            ) => self.hook_stamp.is_none() && self.audit.hook.is_none() && event_hook.is_none(),
            (
                IntegrationOperation::UpsertMemory { .. }
                | IntegrationOperation::DeleteMemory { .. },
                8,
            ) => self.hook_stamp.is_none() && self.audit.hook.is_none() && event_hook.is_some(),
            (
                IntegrationOperation::UpsertMemory { .. }
                | IntegrationOperation::DeleteMemory { .. },
                _,
            )
            | (_, 8) => false,
            (IntegrationOperation::ExpireMemoryBatch { .. }, 1) => {
                self.hook_stamp.is_none() && self.audit.hook.is_none() && event_hook.is_none()
            }
            (IntegrationOperation::ExpireMemoryBatch { .. }, 7) => {
                self.hook_stamp.is_none() && self.audit.hook.is_none() && event_hook.is_some()
            }
            (IntegrationOperation::ExpireMemoryBatch { .. }, _) | (_, 7) => false,
            (IntegrationOperation::CreateLabeledResource { application, .. }, 6)
                if application.resource_list_transformation.is_some() =>
            {
                true
            }
            (
                IntegrationOperation::WriteAuthorizedResource {
                    object,
                    authorization,
                },
                6,
            ) if !object.deleted && authorization.resource_list_transformation.is_some() => true,
            (_, 6) => false,
            (IntegrationOperation::RebindIndexGenerationArtifact { .. }, 5) => true,
            (IntegrationOperation::RebindIndexGenerationArtifact { .. }, _) | (_, 5) => false,
            (IntegrationOperation::RecordQueryAudit { .. }, 4) => true,
            (IntegrationOperation::RecordQueryAudit { .. }, _) | (_, 4) => false,
            (IntegrationOperation::PublishHookRule { .. }, 3) => true,
            (IntegrationOperation::PublishHookRule { .. }, _) | (_, 3) => false,
            (IntegrationOperation::CreateLabeledResource { application, .. }, 2) => {
                application.resource_list_transformation.is_none()
            }
            (IntegrationOperation::WriteAuthorizedResource { authorization, .. }, 2) => {
                authorization.resource_list_transformation.is_none()
            }
            (
                IntegrationOperation::CreateLabeledResource { .. }
                | IntegrationOperation::WriteAuthorizedResource { .. },
                _,
            ) => false,
            (_, 1) => true,
            _ => false,
        }
    }
}
