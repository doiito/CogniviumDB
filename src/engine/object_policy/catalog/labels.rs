use super::*;

#[derive(Debug)]
pub(in crate::engine) enum SecurityAdmission {
    Policy(PolicyAdmission),
    Labels(LabelAdmission),
    Anchor(super::anchors::AnchorAdmission),
}
impl SecurityAdmission {
    pub(in crate::engine) fn history_link(
        &self,
        tenant: &str,
    ) -> Result<authority::SecurityHistoryLink> {
        match self {
            Self::Policy(p) => history_link(tenant, p.previous_security, &p.next, p.fingerprint),
            Self::Labels(p) => {
                history_link(tenant, Some(p.previous_security), &p.next, p.fingerprint)
            }
            Self::Anchor(p) => p.history_link(tenant),
        }
    }

    pub(in crate::engine) fn neutral_transition(
        &self,
        record: &IntegrationRecord,
    ) -> Option<(ObjectSecurityState, ObjectSecurityState)> {
        match (self, &record.operation) {
            (Self::Labels(admission), IntegrationOperation::CreateLabeledResource { .. }) => {
                Some((admission.previous_security, admission.next_security))
            }
            _ => None,
        }
    }
}

pub(in crate::engine) struct LabelAdmission {
    previous: Watermark,
    previous_security: ObjectSecurityState,
    revision: u64,
    next_revision: u64,
    next: PersistentMap<[u8; 32], Entry>,
    next_security: ObjectSecurityState,
    fingerprint: [u8; 32],
    response: (String, u64),
    _transition: object_labels::PreparedLabelTransition,
}
impl std::fmt::Debug for LabelAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LabelAdmission").finish_non_exhaustive()
    }
}
impl PolicyCatalog {
    pub(in crate::engine) fn prepare_security(
        &self,
        record: &IntegrationRecord,
    ) -> Result<SecurityAdmission> {
        match record.operation {
            IntegrationOperation::CreateLabeledResource { .. } => {
                self.prepare_created(record).map(SecurityAdmission::Labels)
            }
            IntegrationOperation::PublishObjectPolicy { .. }
            | IntegrationOperation::PublishLinkedObjectPolicy { .. } => {
                self.prepare(record).map(SecurityAdmission::Policy)
            }
            IntegrationOperation::UpdateObjectLabels { .. } => {
                self.prepare_labels(record).map(SecurityAdmission::Labels)
            }
            IntegrationOperation::BindObjectSecurityAnchor { .. } => {
                self.prepare_anchor(record).map(SecurityAdmission::Anchor)
            }
            _ => Err(corrupt_message("unexpected security operation")),
        }
    }
    fn prepare_labels(&self, record: &IntegrationRecord) -> Result<LabelAdmission> {
        let IntegrationOperation::UpdateObjectLabels { application: app } = &record.operation
        else {
            return Err(corrupt_message("unexpected label operation"));
        };
        let previous = self
            .watermark(&record.tenant_id)?
            .ok_or_else(|| corrupt_message("label transaction has no policy"))?;
        let previous_security = self
            .security_state(&record.tenant_id)?
            .ok_or_else(|| corrupt_message("label transaction has no security predecessor"))?;
        if previous_security.predecessor() != app.predecessor
            || previous.generation != app.policy_generation
            || previous.digest != app.policy_digest
        {
            return Err(corrupt_message(
                "label transaction security or policy predecessor differs",
            ));
        }
        let transition = object_labels::prepare_transition(record, &self.parent_memory)?;
        let fingerprint = object_labels::record_fingerprint(record)?;
        self.prepare_label_root(
            record,
            previous,
            previous_security,
            transition,
            fingerprint,
            (
                object_labels::identity(&record.tenant_id, &app.value.target)?,
                app.value.revision,
            ),
        )
    }
    fn prepare_created(&self, record: &IntegrationRecord) -> Result<LabelAdmission> {
        let IntegrationOperation::CreateLabeledResource {
            object,
            application: app,
            ..
        } = &record.operation
        else {
            return Err(corrupt_message("unexpected atomic creation operation"));
        };
        let previous = self
            .watermark(&record.tenant_id)?
            .ok_or_else(|| corrupt_message("atomic creation has no published policy"))?;
        let previous_security = self
            .security_state(&record.tenant_id)?
            .ok_or_else(|| corrupt_message("atomic creation has no security predecessor"))?;
        let metadata = &app.value.metadata;
        let profile = metadata
            .classification
            .as_deref()
            .zip(metadata.source.as_deref())
            .map(|(classification, source)| {
                cognivium_policy::creation_defaults_digest(classification, source, &metadata.labels)
            });
        if previous_security.predecessor() != app.predecessor
            || previous.generation != app.policy_generation
            || previous.digest != app.policy_digest
            || previous.creation_defaults_digest.is_none()
            || profile != previous.creation_defaults_digest
        {
            return Err(corrupt_message(
                "atomic creation policy defaults or security predecessor differ",
            ));
        }
        let transition = object_labels::prepare_created_transition(record, &self.parent_memory)?;
        let fingerprint = object_labels::created_fingerprint(record)?;
        self.prepare_label_root(
            record,
            previous,
            previous_security,
            transition,
            fingerprint,
            (object.id.clone(), object.version),
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn prepare_label_root(
        &self,
        record: &IntegrationRecord,
        previous: Watermark,
        previous_security: ObjectSecurityState,
        transition: object_labels::PreparedLabelTransition,
        fingerprint: [u8; 32],
        response: (String, u64),
    ) -> Result<LabelAdmission> {
        let security = ObjectSecurityState::advance(
            Some(previous_security),
            &record.tenant_id,
            record.commit_seq,
            previous.digest,
            transition.update.root(),
            fingerprint,
        )?;
        let neutral_epoch = if matches!(
            record.operation,
            IntegrationOperation::CreateLabeledResource { .. }
        ) {
            let previous = self
                .entry(&record.tenant_id)?
                .ok_or_else(|| corrupt_message("atomic creation has no decision predecessor"))?;
            let epoch = previous.decision_epoch();
            if epoch.generation() > previous_security.generation() {
                return Err(corrupt_message(
                    "atomic creation decision predecessor exceeds security head",
                ));
            }
            Some(match &previous.neutral_epoch {
                Some(owner) => owner.clone(),
                None => Arc::new(
                    Retained::new(&self.parent_memory, 0, || previous_security)
                        .map_err(validation::memory_error)?,
                ),
            })
        } else {
            None
        };
        let anchor = self.anchor_authority(&record.tenant_id)?;
        let legacy_link_commit = self
            .entry(&record.tenant_id)?
            .map_or(0, |entry| entry.legacy_link_commit);
        let mut next = self.entries.clone();
        next.try_insert_with(
            *blake3::hash(record.tenant_id.as_bytes()).as_bytes(),
            512,
            || Entry {
                tenant: record.tenant_id.clone(),
                watermark: previous,
                security,
                neutral_epoch,
                anchor,
                legacy_link_commit,
            },
        )
        .map_err(validation::memory_error)?;
        let next_revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| corrupt_message("security catalog revision exhausted"))?;
        Ok(LabelAdmission {
            previous,
            previous_security,
            revision: self.revision,
            next_revision,
            next,
            next_security: security,
            fingerprint,
            response,
            _transition: transition,
        })
    }
    pub(in crate::engine) fn apply_security(
        &mut self,
        admission: SecurityAdmission,
        record: &IntegrationRecord,
    ) -> Result<(String, u64)> {
        match admission {
            SecurityAdmission::Policy(prepared) => self.apply(prepared, record),
            SecurityAdmission::Anchor(prepared) => self.apply_anchor(prepared, record),
            SecurityAdmission::Labels(prepared) => {
                if !prepared.next.budget().shares_account(self.entries.budget())
                    || self.revision != prepared.revision
                    || self.watermark(&record.tenant_id)? != Some(prepared.previous)
                    || self.security_state(&record.tenant_id)? != Some(prepared.previous_security)
                    || match record.operation {
                        IntegrationOperation::CreateLabeledResource { .. } => {
                            object_labels::created_fingerprint(record)?
                        }
                        _ => object_labels::record_fingerprint(record)?,
                    } != prepared.fingerprint
                {
                    return Err(corrupt_message(
                        "label admission no longer matches durable security state",
                    ));
                }
                self.entries = prepared.next;
                self.revision = prepared.next_revision;
                self.labels_present = true;
                Ok(prepared.response)
            }
        }
    }
}
