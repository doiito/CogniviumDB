use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use cognivium_policy::ObjectKind;
use cogniviumdb::engine::{
    ObjectLabelPrincipal, ObjectLabelRequestScope, ObjectPolicyRequestScope,
};
use cogniviumdb::model::{
    ObjectLabelConstraints, ObjectLabelMetadata, ObjectLabelTarget, ObjectLabelUpdateRequest,
    ResourcePayload, ResourceWriteRequest,
};
use cogniviumdb::{
    Database, DatabaseConfig, Deadline, ObjectPolicyFilePublishOptions, ObjectSecurityAnchorControl,
};
use serde::Serialize;

use super::filesystem::{create_private_directory, write_private};
use super::layout::{ArmLayout, Layout};
use crate::{FixtureError, FixtureResult};

const TENANT: &str = "tenant-a";
const AUTHORITY: &str = "grpc-performance-fixture";

#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) struct FixtureShape {
    pub(crate) resources: usize,
    pub(crate) small_rows: usize,
    pub(crate) small_bytes: usize,
    pub(crate) medium_rows: usize,
    pub(crate) medium_bytes: usize,
    pub(crate) wide_rows: usize,
    pub(crate) wide_bytes: usize,
}

impl FixtureShape {
    pub(crate) const fn production() -> Self {
        Self {
            resources: 4096,
            small_rows: 3,
            small_bytes: 32,
            medium_rows: 1024,
            medium_bytes: 256,
            wide_rows: 4096,
            wide_bytes: 4096,
        }
    }

    #[cfg(test)]
    pub(crate) const fn test(resources: usize) -> Self {
        Self {
            resources,
            small_rows: 3,
            small_bytes: 32,
            medium_rows: resources,
            medium_bytes: 256,
            wide_rows: resources,
            wide_bytes: 4096,
        }
    }

    fn validate(self) -> FixtureResult<()> {
        if self.resources < 3
            || self.small_rows != 3
            || self.medium_rows > self.resources
            || self.wide_rows != self.resources
            || self.small_bytes != 32
            || self.medium_bytes != 256
            || self.wide_bytes != 4096
        {
            return Err(FixtureError::new("fixture-shape"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct BaseSummary {
    pub(crate) fixture_digest: String,
    pub(crate) base_head_seq: u64,
}

pub(crate) fn seed_base(
    layout: &Layout,
    ordinal: u32,
    shape: FixtureShape,
) -> FixtureResult<BaseSummary> {
    shape.validate()?;
    create_private_directory(&layout.base_source())?;
    write_control(&layout.base_control(), &layout.base_source())?;
    let db = Database::open(DatabaseConfig::new(layout.base_database()))
        .map_err(|_| FixtureError::new("fixture-database-open"))?;
    let control = db
        .prepare_object_security_anchor_control(
            &layout.base_control(),
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .map_err(|_| FixtureError::new("fixture-security-control"))?;
    write_policy(&layout.base_policy())?;
    control
        .publish_policy_file(
            &db,
            TENANT,
            &layout.base_policy(),
            ObjectPolicyFilePublishOptions {
                expected_generation: None,
                idempotency_key: "grpc-performance-policy",
                bootstrap: true,
            },
            &mut control.operation_budget(),
        )
        .map_err(|_| FixtureError::new("fixture-policy"))?;
    let principal = label_principal(ordinal)?;
    let mut fixture = blake3::Hasher::new();
    fixture.update(b"cognivium.grpc-performance-fixture.v1\0");
    fixture.update(&ordinal.to_be_bytes());
    for row in 0..shape.resources {
        seed_resource(&db, &principal, ordinal, row, shape, &mut fixture)?;
    }
    db.checkpoint()
        .map_err(|_| FixtureError::new("fixture-checkpoint"))?;
    db.verify()
        .map_err(|_| FixtureError::new("fixture-verify"))?;
    let base_head_seq = db
        .metrics()
        .map_err(|_| FixtureError::new("fixture-metrics"))?
        .commit_seq;
    drop(control);
    drop(db);
    Ok(BaseSummary {
        fixture_digest: fixture.finalize().to_hex().to_string(),
        base_head_seq,
    })
}

pub(crate) fn activate_arm(arm: &ArmLayout) -> FixtureResult<u64> {
    create_private_directory(&arm.source)?;
    write_control(&arm.control, &arm.source)?;
    let db = Database::open(DatabaseConfig::new(arm.database.clone()))
        .map_err(|_| FixtureError::new("fixture-arm-open"))?;
    let control = db
        .prepare_object_security_anchor_control(
            &arm.control,
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .map_err(|_| FixtureError::new("fixture-arm-control"))?;
    control
        .bind_tenant(&db, TENANT, "grpc-performance-bind")
        .map_err(|_| FixtureError::new("fixture-arm-bind"))?;
    control
        .initialize_source(&db, &mut control.operation_budget())
        .map_err(|_| FixtureError::new("fixture-arm-source"))?;
    control
        .bootstrap_tenant(&db, TENANT, &mut control.operation_budget())
        .map_err(|_| FixtureError::new("fixture-arm-bootstrap"))?;
    let report = control
        .refresh(&db, &AtomicBool::new(false))
        .map_err(|_| FixtureError::new("fixture-arm-refresh"))?;
    if report.current != 1 || report.failed != 0 || report.cancelled {
        return Err(FixtureError::new("fixture-arm-readiness"));
    }
    control
        .check_all(&db, Deadline::after(Duration::from_secs(30)))
        .map_err(|_| FixtureError::new("fixture-arm-readiness"))?;
    db.checkpoint()
        .map_err(|_| FixtureError::new("fixture-arm-checkpoint"))?;
    db.verify()
        .map_err(|_| FixtureError::new("fixture-arm-verify"))?;
    let head = db
        .metrics()
        .map_err(|_| FixtureError::new("fixture-arm-metrics"))?
        .commit_seq;
    drop(control);
    drop(db);
    Ok(head)
}

fn seed_resource(
    db: &Database,
    principal: &ObjectLabelPrincipal,
    ordinal: u32,
    row: usize,
    shape: FixtureShape,
    fixture: &mut blake3::Hasher,
) -> FixtureResult<()> {
    let id = format!("resource-{row:04}");
    let mut attributes = BTreeMap::new();
    if row < shape.small_rows {
        attributes.insert(
            "small".to_owned(),
            serde_json::Value::String(payload(ordinal, row, "small", shape.small_bytes)?),
        );
    }
    if row < shape.medium_rows {
        attributes.insert(
            "medium".to_owned(),
            serde_json::Value::String(payload(ordinal, row, "medium", shape.medium_bytes)?),
        );
    }
    attributes.insert(
        "wide".to_owned(),
        serde_json::Value::String(payload(ordinal, row, "wide", shape.wide_bytes)?),
    );
    fixture.update(
        &u64::try_from(id.len())
            .map_err(|_| FixtureError::new("fixture-size"))?
            .to_be_bytes(),
    );
    fixture.update(id.as_bytes());
    for (name, value) in &attributes {
        let value = value
            .as_str()
            .ok_or_else(|| FixtureError::new("fixture-payload"))?;
        fixture.update(name.as_bytes());
        fixture.update(
            &u64::try_from(value.len())
                .map_err(|_| FixtureError::new("fixture-size"))?
                .to_be_bytes(),
        );
        fixture.update(value.as_bytes());
    }
    let request = ResourceWriteRequest {
        id: Some(id.clone()),
        payload: ResourcePayload::Resource {
            iri: format!("urn:cognivium:grpc-performance:{ordinal}:{row}"),
            types: vec!["PerformanceFixture".to_owned()],
            scope: "performance".to_owned(),
        },
        attributes,
        expected_version: None,
    };
    let receipt = db
        .upsert_resource(TENANT, &format!("grpc-resource-{row:04}"), &request)
        .map_err(|_| FixtureError::new("fixture-resource"))?;
    db.update_object_labels(
        principal,
        &format!("grpc-label-{row:04}"),
        &ObjectLabelUpdateRequest {
            target: ObjectLabelTarget {
                kind: ObjectKind::Resource,
                id,
            },
            expected_object_version: 1,
            expected_object_commit: receipt.commit_seq,
            expected_revision: None,
            metadata: ObjectLabelMetadata {
                workspace: Some("space-a".to_owned()),
                owner: Some("reader".to_owned()),
                classification: Some("internal".to_owned()),
                source: Some("fixture".to_owned()),
                labels: BTreeMap::new(),
                denied: false,
            },
            deadline_ms: 30_000,
        },
    )
    .map_err(|_| FixtureError::new("fixture-label"))?;
    Ok(())
}

fn payload(ordinal: u32, row: usize, column: &str, bytes: usize) -> FixtureResult<String> {
    if !bytes.is_multiple_of(2) || bytes == 0 {
        return Err(FixtureError::new("fixture-payload-size"));
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.grpc-performance-payload.v1\0");
    hasher.update(&ordinal.to_be_bytes());
    hasher.update(
        &u64::try_from(row)
            .map_err(|_| FixtureError::new("fixture-size"))?
            .to_be_bytes(),
    );
    hasher.update(column.as_bytes());
    let mut raw = vec![0_u8; bytes / 2];
    hasher.finalize_xof().fill(&mut raw);
    let mut encoded = String::with_capacity(bytes);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in raw {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    Ok(encoded)
}

fn label_principal(ordinal: u32) -> FixtureResult<ObjectLabelPrincipal> {
    let context = *blake3::hash(&ordinal.to_be_bytes()).as_bytes();
    ObjectLabelPrincipal::bootstrap(
        TENANT,
        "admin",
        7,
        context,
        ObjectLabelRequestScope {
            context: ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
            constraints: ObjectLabelConstraints::default(),
            expires_at: Deadline::after(Duration::from_secs(60 * 60)),
        },
    )
    .map_err(|_| FixtureError::new("fixture-label-principal"))
}

fn write_control(path: &std::path::Path, source: &std::path::Path) -> FixtureResult<()> {
    let value = serde_json::json!({
        "format":"cognivium.security-anchor-control.v1",
        "source":source,
        "authority":AUTHORITY,
        "mode":"publish",
        "refresh_interval_ms":1000,
        "work_timeout_ms":30000,
        "work_candidates":65536,
        "work_io_bytes":268435456,
        "tenants":[{"tenant":TENANT,"subject":"admin","identity_generation":7}]
    });
    write_private(
        path,
        &serde_json::to_vec(&value).map_err(|_| FixtureError::new("fixture-control"))?,
    )
}

fn write_policy(path: &std::path::Path) -> FixtureResult<()> {
    let value = serde_json::json!({
        "format":"cognivium.object-policy.v1",
        "tenant":TENANT,
        "generation":1,
        "rules":[
            {
                "id":"manage",
                "effect":"allow",
                "actions":["security.policy.manage","security.labels.manage","security.labels.read"],
                "selector":{"subjects":["admin"]},
                "fields":{"all":true,"names":[]}
            },
            {
                "id":"read",
                "effect":"allow",
                "actions":["resource.read"],
                "selector":{
                    "subjects":["reader"],
                    "workspaces":["space-a"],
                    "purposes":["research"],
                    "classifications":["internal"],
                    "sources":["fixture"]
                },
                "fields":{"all":true,"names":[]}
            }
        ]
    });
    write_private(
        path,
        &serde_json::to_vec(&value).map_err(|_| FixtureError::new("fixture-policy"))?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payloads_are_exact_ascii_and_seeded() {
        for bytes in [32, 256, 4096] {
            let first = payload(7, 3, "wide", bytes).unwrap();
            assert_eq!(first.len(), bytes);
            assert!(first.bytes().all(|byte| byte.is_ascii_hexdigit()));
            assert_eq!(first, payload(7, 3, "wide", bytes).unwrap());
            assert_ne!(first, payload(8, 3, "wide", bytes).unwrap());
        }
    }
}
