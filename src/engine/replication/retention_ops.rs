use super::*;

impl Database {
    pub fn register_replication_replica(
        &self,
        replica_id: ReplicaId,
    ) -> Result<ReplicationRetentionStatus> {
        self.require_writable_replication_source()?;
        let _operation = self.replication.begin_operation()?;
        let mut source = self.replication.source.write().map_err(lock_error)?;
        let components = source.as_mut().ok_or_else(not_configured)?;
        let source_state = components.control.state().map_err(replication_error)?;
        let retention = match components.retention.as_ref() {
            Some(retention) => retention,
            None => {
                components.retention = Some(
                    LocalRetentionControl::initialize(
                        &self.replication.root,
                        self.replication.governor.clone(),
                        self.replication.config,
                        self.replication.control_memory.clone(),
                        &source_state,
                    )
                    .map_err(replication_error)?,
                );
                components.retention.as_ref().expect("retention installed")
            }
        };
        retention
            .register(&source_state, replica_id)
            .map_err(replication_error)?;
        retention_status(retention)
    }

    pub fn acknowledge_replication_replica(
        &self,
        acknowledgement: ReplicationAcknowledgement,
    ) -> Result<ReplicationRetentionStatus> {
        self.require_writable_replication_source()?;
        let _operation = self.replication.begin_operation()?;
        let source = self.replication.source.read().map_err(lock_error)?;
        let components = source.as_ref().ok_or_else(not_configured)?;
        let retention = components
            .retention
            .as_ref()
            .ok_or_else(|| Error::CodedConflict {
                code: "REPLICATION_RETENTION_NOT_CONFIGURED".into(),
                message: "replication has no required replica set".into(),
            })?;
        let source_state = components.control.state().map_err(replication_error)?;
        let authoritative = components
            .packages
            .authoritative_digest(&source_state, acknowledgement.installed_head)
            .map_err(replication_error)?;
        retention
            .acknowledge(&source_state, acknowledgement, &authoritative)
            .map_err(replication_error)?;
        retention_status(retention)
    }

    pub fn replication_retention_status(&self) -> Result<ReplicationRetentionStatus> {
        let _operation = self.replication.begin_operation()?;
        let source = self.replication.source.read().map_err(lock_error)?;
        let components = source.as_ref().ok_or_else(not_configured)?;
        let retention = components
            .retention
            .as_ref()
            .ok_or_else(|| Error::CodedConflict {
                code: "REPLICATION_RETENTION_NOT_CONFIGURED".into(),
                message: "replication has no required replica set".into(),
            })?;
        retention_status(retention)
    }

    pub fn reclaim_replication_packages(&self) -> Result<PackageReclamationReceipt> {
        self.require_writable_replication_source()?;
        let _operation = self.replication.begin_operation()?;
        let source = self.replication.source.read().map_err(lock_error)?;
        let components = source.as_ref().ok_or_else(not_configured)?;
        let retention = components
            .retention
            .as_ref()
            .ok_or_else(|| Error::CodedConflict {
                code: "REPLICATION_RETENTION_NOT_CONFIGURED".into(),
                message: "replication has no required replica set".into(),
            })?;
        let source_state = components.control.state().map_err(replication_error)?;
        retention
            .align_source(&source_state)
            .map_err(replication_error)?;
        let floor = retention
            .state()
            .map_err(replication_error)?
            .reclamation_floor()
            .map_err(replication_error)?
            .ok_or_else(|| Error::CodedConflict {
                code: "REPLICATION_ACK_INCOMPLETE".into(),
                message: "not every required replica has acknowledged progress".into(),
            })?;
        components
            .packages
            .reclaim_through(&source_state, floor)
            .map_err(replication_error)
    }

    fn require_writable_replication_source(&self) -> Result<()> {
        if self.config.access_mode.writable() {
            Ok(())
        } else {
            Err(Error::CodedConflict {
                code: "READ_ONLY_REPLICA".into(),
                message: "a read-only replica cannot manage source retention".into(),
            })
        }
    }
}

fn retention_status(retention: &LocalRetentionControl) -> Result<ReplicationRetentionStatus> {
    let state = retention.state().map_err(replication_error)?;
    Ok(ReplicationRetentionStatus {
        required_replicas: state.replicas.len(),
        acknowledged_replicas: state
            .replicas
            .values()
            .filter(|value| value.is_some())
            .count(),
        reclamation_floor: state.reclamation_floor().map_err(replication_error)?,
        revision: state.revision,
    })
}
