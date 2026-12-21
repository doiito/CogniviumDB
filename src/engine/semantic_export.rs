//! Pin a document version and its verified local Context for both database runtimes.
use super::*;

pub(crate) fn validate(tenant: &str, request: &SemanticExportRequest) -> Result<Duration> {
    if tenant.trim().is_empty() {
        return Err(Error::Unauthorized);
    }
    validate_semantic_deadline(request.deadline_ms)?;
    if request.maximum_bytes == 0 || request.maximum_bytes > MAX_SEMANTIC_EXPORT_MAXIMUM_BYTES {
        return Err(Error::InvalidInput(format!(
            "maximum_bytes must be within 1..{MAX_SEMANTIC_EXPORT_MAXIMUM_BYTES}"
        )));
    }
    Ok(Duration::from_millis(request.deadline_ms))
}

pub(in crate::engine) fn inputs<'a>(
    state: &'a State,
    tenant: &str,
    id: &str,
    request: &SemanticExportRequest,
    deadline: Deadline,
) -> Result<(&'a SemanticDocumentRecord, &'a ContextRecord, u64)> {
    deadline.check().map_err(semantic_export_error)?;
    let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
    if snapshot > state.commit_seq {
        return Err(Error::InvalidInput(
            "snapshot is newer than durable head".into(),
        ));
    }
    for row in state.semantic.semantic_document_versions.iter().rev() {
        deadline.check().map_err(semantic_export_error)?;
        if row.id == id
            && row.tenant_id == tenant
            && !row.deleted
            && row.system_from <= snapshot
            && row.system_to.is_none_or(|end| snapshot < end)
        {
            let context = state
                .semantic
                .document_context(tenant, &row.context_hash, row.context_generation)
                .ok_or_else(|| {
                    corrupt_message("semantic document pinned Context record is missing")
                })?;
            return Ok((row, context, snapshot));
        }
    }
    Err(Error::NotFound)
}

pub(in crate::engine) fn render<T>(
    document: SemanticDocumentRecord,
    context_record: ContextRecord,
    snapshot: u64,
    request: &SemanticExportRequest,
    deadline: Deadline,
    take_content: impl FnOnce(String) -> Result<T>,
) -> Result<SemanticDocumentExport<T>> {
    render_selected(
        document,
        context_record,
        snapshot,
        request,
        deadline,
        None,
        take_content,
    )
}

pub(in crate::engine) fn render_selected<T>(
    document: SemanticDocumentRecord,
    context_record: ContextRecord,
    snapshot: u64,
    request: &SemanticExportRequest,
    deadline: Deadline,
    pattern: Option<crate::GraphPattern<'_>>,
    take_content: impl FnOnce(String) -> Result<T>,
) -> Result<SemanticDocumentExport<T>> {
    deadline.check().map_err(semantic_export_error)?;
    let context = verified_context(&document.processed, &context_record)?;
    deadline.check().map_err(semantic_export_error)?;
    let content = match (request.format, pattern) {
        (SemanticExportFormat::NQuads, Some(pattern)) => cognivium_semantic::query_graph(
            &document.processed,
            &context,
            pattern,
            SemanticLimits::default(),
            request.maximum_bytes,
            deadline,
        ),
        (SemanticExportFormat::CompactedJsonLd, _) => export_compacted_json_ld(
            &document.processed,
            &context,
            &context_record.document,
            SemanticLimits::default(),
            request.maximum_bytes,
            deadline,
        ),
        (SemanticExportFormat::NQuads, None) => export_nquads(
            &document.processed,
            &context,
            SemanticLimits::default(),
            request.maximum_bytes,
            deadline,
        ),
    }
    .map_err(semantic_export_error)?;
    let export_profile = cognivium_semantic::semantic_export_profile(
        &document.processed,
        &context,
        matches!(request.format, SemanticExportFormat::CompactedJsonLd),
    );
    let content_digest = Digest::blake3(content.as_bytes());
    deadline.check().map_err(semantic_export_error)?;
    Ok(SemanticDocumentExport {
        profile: export_profile.into(),
        format: request.format,
        media_type: match request.format {
            SemanticExportFormat::CompactedJsonLd => "application/ld+json; charset=utf-8".into(),
            SemanticExportFormat::NQuads => "application/n-quads; charset=utf-8".into(),
        },
        semantic_document_id: document.id,
        semantic_document_version: document.version,
        snapshot_seq: snapshot,
        context_hash: document.context_hash,
        context_generation: document.context_generation,
        dataset_digest: digest_string(&document.processed.dataset_digest),
        content_digest: digest_string(&content_digest),
        content_bytes: content.len(),
        content: take_content(content)?,
    })
}

#[cfg(feature = "sql")]
pub(in crate::engine) fn edges(
    processed: &cognivium_semantic::ProcessedDocument,
    record: &ContextRecord,
    pattern: crate::GraphPattern<'_>,
    max_bytes: usize,
    deadline: Deadline,
) -> Result<std::collections::BTreeSet<cognivium_semantic::GraphEdge>> {
    deadline.check().map_err(semantic_export_error)?;
    let context = verified_context(processed, record)?;
    cognivium_semantic::graph_edges(
        processed,
        &context,
        pattern,
        SemanticLimits::default(),
        max_bytes,
        deadline,
    )
    .map_err(semantic_export_error)
}

#[cfg(feature = "sql")]
pub(in crate::engine) fn validate_pattern(pattern: crate::GraphPattern<'_>) -> Result<()> {
    cognivium_semantic::validate_graph_pattern(pattern, SemanticLimits::default())
        .map_err(semantic_export_error)
}
fn verified_context(
    processed: &cognivium_semantic::ProcessedDocument,
    context_record: &ContextRecord,
) -> Result<cognivium_semantic::ActiveContext> {
    let context = compile_verified_context_record(context_record)?;
    let profile = ProcessingProfile::registered(&context_record.processing_profile, &context)
        .map_err(integration_corruption)?;
    if profile.name() != processed.profile {
        return Err(corrupt_message(
            "semantic document processing profile differs from pinned Context",
        ));
    }
    Ok(context)
}
