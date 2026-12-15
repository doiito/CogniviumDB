//! Replay contract for content-free Query Hook audit pages.
//! Atomic query publication is gated on a durable receipt; paged publication stays closed.
use super::*;
use cognivium_hook_ir::Stage;
use serde::Serialize;
use std::io::Write;

pub(super) fn validate(
    state: &State,
    record: &IntegrationRecord,
    page: &QueryAuditPage,
) -> Result<()> {
    validate_envelope(record, page)?;
    let committed_at = u64::try_from(record.committed_at)
        .map_err(|_| corrupt_message("Query audit commit time is invalid"))?;
    let rule = state
        .hooks
        .current(&record.tenant_id, Stage::Query, committed_at)
        .map_err(|_| corrupt_message("Query audit rule is expired or revoked at commit"))?
        .ok_or_else(|| corrupt_message("Query audit lacks an active signed rule"))?;
    if !rule.is_query_audit_action() {
        return Err(corrupt_message(
            "Query audit rule has no signed audit action",
        ));
    }
    if state.hooks.stamp(&record.tenant_id, Stage::Query) != Some(page.rule_stamp) {
        return Err(corrupt_message(
            "Query audit rule generation differs from durable state",
        ));
    }
    Ok(())
}

pub(super) fn validate_envelope(record: &IntegrationRecord, page: &QueryAuditPage) -> Result<()> {
    let is_hex = |value: &str| {
        value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    };
    if record.format_version != 4
        || page.execution_id.len() != 32
        || !is_hex(&page.execution_id)
        || record.idempotency_key
            != format!("query-audit:{}:{}", page.execution_id, page.page_ordinal)
        || record.request_digest.is_some()
        || record.hook_stamp.is_some()
        || record.outbox.is_some()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.subject.is_empty()
        || record.audit.subject.len() > 512
        || record.audit.subject.trim() != record.audit.subject
        || record
            .audit
            .subject
            .bytes()
            .any(|byte| byte.is_ascii_control())
        || record.audit.action != "query_page_prepared"
        || record.audit.outcome != "committed"
        || !record.audit.object_ids.is_empty()
        || record.audit.hook.is_some()
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || record.audit.id != record.idempotency_key
        || page.snapshot_seq >= record.commit_seq
        || page.row_count > 10_000
        || (page.publication == QueryAuditPublication::Atomic && page.page_ordinal != 0)
    {
        return Err(corrupt_message(
            "Query audit envelope differs from its durable transaction",
        ));
    }
    Ok(())
}

const MAX_HISTORY_ROWS: usize = 256;
const MAX_HISTORY_BYTES: usize = 16 * 1024 * 1024;
const MAX_HISTORY_DEADLINE_MS: u64 = 30_000;
const OWNED_ENTRY_BYTES: usize = 4 * 1024;

fn digest<T: Serialize>(domain: &[u8], value: &T) -> Result<[u8; 32]> {
    let mut writer = cognivium_common::stream_io::DigestWriter::default();
    writer.write_all(domain)?;
    serde_json::to_writer(&mut writer, value)?;
    Ok(writer.finish().0)
}

#[derive(Debug, Clone)]
pub(in crate::engine) struct QueryAuditBasis {
    execution_id: String,
    identity_digest: [u8; 32],
    rule_stamp: cognivium_hook_ir::RuleStamp,
    authorization_digest: [u8; 32],
    plan_digest: [u8; 32],
    snapshot_seq: u64,
    request_digest: [u8; 32],
}

impl QueryAuditBasis {
    pub(in crate::engine) fn rule_stamp(&self) -> cognivium_hook_ir::RuleStamp {
        self.rule_stamp
    }

    pub(in crate::engine) fn page(
        &self,
        publication: QueryAuditPublication,
        ordinal: u64,
        rows: &[serde_json::Value],
    ) -> Result<QueryAuditPage> {
        let page_ordinal = u32::try_from(ordinal)
            .map_err(|_| Error::InvalidInput("Query audit page ordinal exceeds u32".into()))?;
        Ok(QueryAuditPage {
            execution_id: self.execution_id.clone(),
            page_ordinal,
            identity_digest: self.identity_digest,
            rule_stamp: self.rule_stamp,
            authorization_digest: self.authorization_digest,
            plan_digest: self.plan_digest,
            snapshot_seq: self.snapshot_seq,
            request_digest: self.request_digest,
            publication,
            row_count: u32::try_from(rows.len())
                .map_err(|_| Error::InvalidInput("Query audit row count exceeds u32".into()))?,
            result_digest: digest(b"cognivium.query-audit.result.v1\0", &rows)?,
        })
    }
}

impl Database {
    pub(in crate::engine) fn prepare_query_audit_basis(
        &self,
        context: &SecurityQueryContext,
        request: &QueryRequest,
        authorization: &cognivium_query::QueryAuthorizationPlan,
        response: &AuthorizedQueryResponse,
        stamp: cognivium_hook_ir::RuleStamp,
        page_rows: Option<usize>,
    ) -> Result<QueryAuditBasis> {
        let value = response.value(self)?;
        prepare_basis(
            context,
            request,
            authorization,
            &value.plan,
            value.snapshot_seq,
            stamp,
            match page_rows {
                Some(rows) => QueryAuditRequestShape::Materialized(rows),
                None => QueryAuditRequestShape::Atomic,
            },
        )
    }

    pub(in crate::engine) fn commit_atomic_query_audit(
        &self,
        context: &SecurityQueryContext,
        basis: &QueryAuditBasis,
        response: &AuthorizedQueryResponse,
    ) -> Result<()> {
        let value = response.value(self)?;
        let page = basis.page(QueryAuditPublication::Atomic, 0, &value.rows)?;
        self.commit_query_audit_page(context, page, &|| {
            response.value(self)?;
            Ok(())
        })
    }

    pub(in crate::engine) fn commit_query_audit_page(
        &self,
        context: &SecurityQueryContext,
        page: QueryAuditPage,
        source_gate: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let tenant = context.audit_tenant();
        let subject = context.audit_subject();
        let idempotency_key = format!("query-audit:{}:{}", page.execution_id, page.page_ordinal);
        let deadline = context.audit_deadline();
        let _commit = self.try_lock_commit()?;
        let final_gate = || {
            context.verify_audit(self)?;
            source_gate()
        };
        self.commit_integration_with_resources_and_gate(
            tenant,
            &idempotency_key,
            IntegrationOperation::RecordQueryAudit {
                page: Box::new(page),
            },
            "query_page_prepared",
            "",
            "",
            0,
            subject,
            None,
            Some(deadline),
            None,
            None,
            None,
            None,
            Some(&final_gate),
            None,
        )?;
        if !self.is_ready() {
            return Err(Error::RecoveryRequired {
                code: "QUERY_AUDIT_POST_COMMIT_RECOVERY".into(),
                message: "query audit committed but runtime requires recovery before publication"
                    .into(),
            });
        }
        Ok(())
    }
}

enum QueryAuditRequestShape {
    Atomic,
    Materialized(usize),
    Streaming(usize),
}

pub(in crate::engine) fn prepare_streaming_query_audit_basis(
    context: &SecurityQueryContext,
    request: &QueryRequest,
    authorization: &cognivium_query::QueryAuthorizationPlan,
    plan: &QueryPlanTrace,
    snapshot_seq: u64,
    stamp: cognivium_hook_ir::RuleStamp,
    page_rows: usize,
) -> Result<QueryAuditBasis> {
    prepare_basis(
        context,
        request,
        authorization,
        plan,
        snapshot_seq,
        stamp,
        QueryAuditRequestShape::Streaming(page_rows),
    )
}

fn prepare_basis(
    context: &SecurityQueryContext,
    request: &QueryRequest,
    authorization: &cognivium_query::QueryAuthorizationPlan,
    plan: &QueryPlanTrace,
    snapshot_seq: u64,
    stamp: cognivium_hook_ir::RuleStamp,
    shape: QueryAuditRequestShape,
) -> Result<QueryAuditBasis> {
    let tenant = context.audit_tenant();
    let subject = context.audit_subject().to_owned();
    Ok(QueryAuditBasis {
        execution_id: Uuid::new_v4().simple().to_string(),
        identity_digest: context.identity_context_digest(),
        rule_stamp: stamp,
        authorization_digest: digest(b"cognivium.query-audit.authorization.v1\0", authorization)?,
        plan_digest: digest(
            b"cognivium.query-audit.plan.v1\0",
            &(&plan.plan_digest, &plan.physical_plan_digest),
        )?,
        snapshot_seq,
        request_digest: match shape {
            QueryAuditRequestShape::Materialized(page_rows) => digest(
                b"cognivium.query-audit.materialized-request.v1\0",
                &(tenant, &subject, request, page_rows),
            )?,
            QueryAuditRequestShape::Streaming(page_rows) => digest(
                b"cognivium.query-audit.streaming-request.v1\0",
                &(tenant, &subject, request, page_rows),
            )?,
            QueryAuditRequestShape::Atomic => digest(
                b"cognivium.query-audit.request.v1\0",
                &(tenant, &subject, request),
            )?,
        },
    })
}

impl Database {
    /// Host-level audit read. Network callers must authorize this operation
    /// before binding a tenant; this method itself never grants data access.
    pub fn query_audit_history(
        &self,
        tenant: &str,
        request: &QueryAuditHistoryRequest,
    ) -> Result<QueryAuditHistoryPage> {
        TenantId::parse(tenant)
            .map_err(|_| Error::InvalidInput("Query audit tenant is invalid".into()))?;
        if request.max_rows == 0
            || request.max_rows > MAX_HISTORY_ROWS.min(self.config.storage.max_range_page_rows)
            || request.max_materialized_bytes == 0
            || request.max_materialized_bytes
                > MAX_HISTORY_BYTES.min(self.config.storage.max_range_page_materialized_bytes)
            || request.deadline_ms == 0
            || request.deadline_ms > MAX_HISTORY_DEADLINE_MS
        {
            return Err(Error::InvalidInput(
                "Query audit page exceeds its row, byte or deadline bound".into(),
            ));
        }
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let (head, authority) = {
            let _commit = self.try_lock_consistent_read()?;
            let head = self.state.read().map_err(lock_error)?.commit_seq;
            if self.storage.head().map_err(storage_error)?.0 != head {
                return Err(Error::Conflict(
                    "Query audit authority requires recovery".into(),
                ));
            }
            let authority =
                authority::AuthorityRepository::capture_authority(&self.storage, head, head)?;
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            (head, authority)
        };
        let through_seq = request.through_seq.unwrap_or(head);
        if through_seq > head || request.after_seq > through_seq {
            return Err(Error::InvalidInput(
                "Query audit cursor is outside its fixed head".into(),
            ));
        }
        if request.after_seq == through_seq {
            return Ok(QueryAuditHistoryPage {
                through_seq,
                entries: Vec::new(),
                next_after_seq: None,
                _memory: None,
            });
        }
        let owned_rows = request
            .max_rows
            .checked_mul(OWNED_ENTRY_BYTES)
            .ok_or_else(|| Error::InvalidInput("Query audit output size overflow".into()))?;
        let reservation_bytes = request
            .max_materialized_bytes
            .checked_add(owned_rows)
            .ok_or_else(|| {
                Error::InvalidInput("Query audit materialization size overflow".into())
            })?;
        let mut owner = self
            .resource_governor
            .retained_memory()
            .reserve(reservation_bytes)
            .map_err(|error| Error::Backpressure {
                code: "QUERY_AUDIT_READ_MEMORY".into(),
                message: error.message,
            })?;
        let locators = authority.query_audit_locators(
            tenant,
            request.after_seq,
            through_seq,
            request.max_rows,
            request.max_materialized_bytes,
            deadline,
        )?;
        let mut materialized_bytes = locators.materialized_bytes;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(locators.entries.len())
            .map_err(|_| Error::Backpressure {
                code: "QUERY_AUDIT_READ_MEMORY".into(),
                message: "Query audit page allocation failed".into(),
            })?;
        for locator in &locators.entries {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            authority.visit_durable_record_bytes(
                CommitSeq(locator.commit_seq),
                crate::security_wire::MAXIMUM_QUERY_AUDIT_BYTES,
                deadline,
                &mut |bytes| {
                    materialized_bytes = materialized_bytes
                        .checked_add(bytes.len())
                        .filter(|count| *count <= request.max_materialized_bytes)
                        .ok_or_else(|| Error::Backpressure {
                            code: "QUERY_AUDIT_READ_BYTES".into(),
                            message: "Query audit WAL materialization exceeds request bound".into(),
                        })?;
                    let decoded = crate::security_wire::decode_with(bytes, |size| {
                        self.resource_governor.retained_memory().reserve(size)
                    })?;
                    let DurableRecord::Integration(record) = decoded else {
                        return Err(corrupt_message(
                            "Query audit locator names a non-integration WAL record",
                        ));
                    };
                    let IntegrationOperation::RecordQueryAudit { page } = &record.operation else {
                        return Err(corrupt_message(
                            "Query audit locator names a non-audit WAL operation",
                        ));
                    };
                    validate_envelope(&record, page)?;
                    if record.commit_seq != locator.commit_seq
                        || record.tenant_id != tenant
                        || page.execution_id != locator.execution_id
                        || page.page_ordinal != locator.page_ordinal
                    {
                        return Err(corrupt_message("Query audit locator and WAL record differ"));
                    }
                    entries.push(QueryAuditHistoryEntry {
                        audit: record.audit.clone(),
                        page: (**page).clone(),
                    });
                    Ok(())
                },
            )?;
        }
        let retained_bytes = entries
            .len()
            .checked_mul(OWNED_ENTRY_BYTES)
            .ok_or_else(|| Error::InvalidInput("Query audit page output size overflow".into()))?;
        owner
            .shrink(owner.bytes() - retained_bytes)
            .map_err(|error| Error::Backpressure {
                code: "QUERY_AUDIT_READ_MEMORY".into(),
                message: error.message,
            })?;
        Ok(QueryAuditHistoryPage {
            through_seq,
            entries,
            next_after_seq: locators.next_after_seq,
            _memory: (retained_bytes != 0).then_some(owner),
        })
    }
}
