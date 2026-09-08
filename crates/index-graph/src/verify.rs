use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Result, StableError};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::config::GraphConfig;
use crate::model::{BaseData, EdgeDocument, EdgeKey, OverlayData, VertexKey};

pub(crate) fn base(data: &BaseData, config: &GraphConfig, base_watermark: CommitSeq) -> Result<()> {
    data.topology
        .verify()
        .map_err(|_| corrupt("CSR/CSC topology verification failed"))?;
    if data.documents.len() != data.topology.edge_count()
        || exceeds(data.documents.len(), config.max_edges)
        || exceeds(data.topology.vertex_count(), config.max_vertices)
        || exceeds(
            data.topology.adjacency_count(),
            config.max_adjacency_entries,
        )
    {
        return Err(corrupt("base topology counts are invalid"));
    }
    for (ordinal, (key, document)) in data.documents.iter().enumerate() {
        validate_document(key, document, config, base_watermark)?;
        let ordinal = u32::try_from(ordinal).map_err(|_| corrupt("edge ordinal overflow"))?;
        let edge = data
            .topology
            .edge(ordinal)
            .ok_or_else(|| corrupt("edge row is missing from topology"))?;
        let source = data
            .topology
            .vertex(edge.source_ordinal)
            .ok_or_else(|| corrupt("source vertex ordinal is invalid"))?;
        let destination = edge
            .destination_ordinal
            .map(|value| {
                data.topology
                    .vertex(value)
                    .ok_or_else(|| corrupt("destination vertex ordinal is invalid"))
            })
            .transpose()?;
        if &edge.id != key
            || source != &document.source
            || destination != document.destination.as_ref()
        {
            return Err(corrupt("edge row and topology endpoints disagree"));
        }
    }
    Ok(())
}

pub(crate) fn overlay(
    base: &BaseData,
    overlay: &OverlayData,
    config: &GraphConfig,
    base_watermark: CommitSeq,
) -> Result<()> {
    if overlay.watermark < base_watermark
        || exceeds(overlay.changes.len(), config.max_overlay_edges)
        || exceeds(
            base.topology
                .vertex_count()
                .saturating_add(overlay.vertex_refs.len()),
            config.max_vertices,
        )
    {
        return Err(corrupt("overlay watermark or counts are invalid"));
    }
    let mut outgoing = BTreeMap::<VertexKey, BTreeSet<EdgeKey>>::new();
    let mut incoming = BTreeMap::<VertexKey, BTreeSet<EdgeKey>>::new();
    let mut references = BTreeMap::<VertexKey, u64>::new();
    let mut live_edges =
        u64::try_from(base.documents.len()).map_err(|_| corrupt("base edge count overflow"))?;
    for (key, change) in &overlay.changes {
        let existed = base.documents.contains_key(key);
        match change {
            Some(document) => {
                validate_document(key, document, config, overlay.watermark)?;
                if !existed {
                    live_edges = live_edges
                        .checked_add(1)
                        .ok_or_else(|| corrupt("live edge count overflow"))?;
                }
                outgoing
                    .entry(document.source.clone())
                    .or_default()
                    .insert(key.clone());
                add_ref(&mut references, document.source.clone())?;
                if let Some(destination) = &document.destination {
                    incoming
                        .entry(destination.clone())
                        .or_default()
                        .insert(key.clone());
                    add_ref(&mut references, destination.clone())?;
                }
            }
            None if existed => {
                live_edges = live_edges
                    .checked_sub(1)
                    .ok_or_else(|| corrupt("live edge count underflow"))?;
            }
            None => {}
        }
    }
    if outgoing != overlay.outgoing
        || incoming != overlay.incoming
        || references != overlay.vertex_refs
        || live_edges != overlay.live_edges
        || live_edges > config.max_edges
    {
        return Err(corrupt("overlay postings or live count disagree"));
    }
    Ok(())
}

pub(crate) fn validate_document(
    key: &EdgeKey,
    document: &EdgeDocument,
    config: &GraphConfig,
    watermark: CommitSeq,
) -> Result<()> {
    if key.tenant != document.source.tenant
        || document
            .destination
            .as_ref()
            .is_some_and(|destination| destination.tenant != key.tenant)
        || key.id.is_empty()
        || document.source.id.is_empty()
        || document
            .destination
            .as_ref()
            .is_some_and(|destination| destination.id.is_empty())
        || document.relationship_type.trim().is_empty()
        || document.relationship_type.len()
            > usize::try_from(config.max_relationship_type_bytes).unwrap_or(usize::MAX)
        || document
            .valid_to
            .is_some_and(|end| end <= document.valid_from)
        || document.source_commit > watermark
        || TenantId::parse(&key.tenant).is_err()
        || ResourceId::parse(&key.id).is_err()
        || ResourceId::parse(&document.source.id).is_err()
        || document
            .destination
            .as_ref()
            .is_some_and(|destination| ResourceId::parse(&destination.id).is_err())
    {
        return Err(corrupt("edge document is invalid"));
    }
    Ok(())
}

fn add_ref(references: &mut BTreeMap<VertexKey, u64>, vertex: VertexKey) -> Result<()> {
    let value = references.entry(vertex).or_default();
    *value = value
        .checked_add(1)
        .ok_or_else(|| corrupt("vertex reference count overflow"))?;
    Ok(())
}

fn exceeds(value: usize, maximum: u64) -> bool {
    u64::try_from(value).map_or(true, |value| value > maximum)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_INDEX_CORRUPT", message)
}
