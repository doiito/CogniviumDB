use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Result, StableError};
use cognivium_graph_topology::{TopologyEdge, compact::CsrCscTopology};
use cognivium_index_api::{DeltaOperation, GraphEdgeDelta, IndexDelta};
use cognivium_types::CommitSeq;

use crate::config::GraphConfig;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct EdgeKey {
    pub tenant: String,
    pub id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct VertexKey {
    pub tenant: String,
    pub id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EdgeDocument {
    pub source: VertexKey,
    pub destination: Option<VertexKey>,
    pub relationship_type: String,
    pub valid_from: i64,
    pub valid_to: Option<i64>,
    pub source_commit: CommitSeq,
}

impl EdgeDocument {
    pub(crate) fn visible_at(&self, valid_at: i64) -> bool {
        self.valid_from <= valid_at && self.valid_to.is_none_or(|end| valid_at < end)
    }

    pub(crate) fn endpoints(&self) -> impl Iterator<Item = &VertexKey> {
        std::iter::once(&self.source).chain(self.destination.as_ref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BaseData {
    pub topology: CsrCscTopology<VertexKey, EdgeKey>,
    pub documents: BTreeMap<EdgeKey, EdgeDocument>,
}

impl BaseData {
    pub(crate) fn build(documents: BTreeMap<EdgeKey, EdgeDocument>) -> Result<Self> {
        let topology = CsrCscTopology::build(
            documents
                .iter()
                .map(|(key, document)| TopologyEdge {
                    id: key.clone(),
                    source: document.source.clone(),
                    destination: document.destination.clone(),
                })
                .collect(),
        )?;
        Ok(Self {
            topology,
            documents,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct OverlayData {
    pub changes: BTreeMap<EdgeKey, Option<EdgeDocument>>,
    pub outgoing: BTreeMap<VertexKey, BTreeSet<EdgeKey>>,
    pub incoming: BTreeMap<VertexKey, BTreeSet<EdgeKey>>,
    pub vertex_refs: BTreeMap<VertexKey, u64>,
    pub watermark: CommitSeq,
    pub live_edges: u64,
}

impl OverlayData {
    pub(crate) fn empty(watermark: CommitSeq, live_edges: u64) -> Self {
        Self {
            changes: BTreeMap::new(),
            outgoing: BTreeMap::new(),
            incoming: BTreeMap::new(),
            vertex_refs: BTreeMap::new(),
            watermark,
            live_edges,
        }
    }

    pub(crate) fn current_entry<'a>(
        &'a self,
        base: &'a BaseData,
        key: &EdgeKey,
    ) -> Option<(&'a EdgeKey, &'a EdgeDocument)> {
        match self.changes.get_key_value(key) {
            Some((stored, change)) => change.as_ref().map(|document| (stored, document)),
            None => base.documents.get_key_value(key),
        }
    }

    pub(crate) fn replace(&mut self, key: EdgeKey, document: Option<EdgeDocument>) {
        if let Some(Some(previous)) = self.changes.get(&key).cloned() {
            remove_posting(&mut self.outgoing, &previous.source, &key);
            decrement_ref(&mut self.vertex_refs, &previous.source);
            if let Some(destination) = &previous.destination {
                remove_posting(&mut self.incoming, destination, &key);
                decrement_ref(&mut self.vertex_refs, destination);
            }
        }
        if let Some(document) = &document {
            self.outgoing
                .entry(document.source.clone())
                .or_default()
                .insert(key.clone());
            increment_ref(&mut self.vertex_refs, document.source.clone());
            if let Some(destination) = &document.destination {
                self.incoming
                    .entry(destination.clone())
                    .or_default()
                    .insert(key.clone());
                increment_ref(&mut self.vertex_refs, destination.clone());
            }
        }
        self.changes.insert(key, document);
    }
}

#[derive(Debug, Clone)]
pub(crate) enum PreparedMutation {
    Upsert(EdgeKey, EdgeDocument),
    Delete(EdgeKey),
    Noop,
}

impl PreparedMutation {
    pub(crate) fn key(&self) -> Option<&EdgeKey> {
        match self {
            Self::Upsert(key, _) | Self::Delete(key) => Some(key),
            Self::Noop => None,
        }
    }

    pub(crate) fn document(&self) -> Option<&EdgeDocument> {
        match self {
            Self::Upsert(_, document) => Some(document),
            Self::Delete(_) | Self::Noop => None,
        }
    }
}

pub(crate) fn prepare(delta: &IndexDelta, config: &GraphConfig) -> Result<PreparedMutation> {
    let key = EdgeKey {
        tenant: delta.tenant.as_str().to_owned(),
        id: delta.resource_id.as_str().to_owned(),
    };
    match delta.operation {
        DeltaOperation::Upsert => Ok(PreparedMutation::Upsert(
            key,
            document(
                delta.graph.as_ref().ok_or_else(|| {
                    StableError::new(
                        "INVALID_GRAPH_DELTA",
                        "graph upsert requires typed edge data",
                    )
                })?,
                delta,
                config,
            )?,
        )),
        DeltaOperation::Delete => Ok(PreparedMutation::Delete(key)),
        DeltaOperation::Noop => Ok(PreparedMutation::Noop),
    }
}

fn document(
    graph: &GraphEdgeDelta,
    delta: &IndexDelta,
    config: &GraphConfig,
) -> Result<EdgeDocument> {
    if graph.relationship_type.trim().is_empty()
        || graph.relationship_type.len()
            > usize::try_from(config.max_relationship_type_bytes).unwrap_or(usize::MAX)
        || graph.valid_to.is_some_and(|end| end <= graph.valid_from)
    {
        return Err(StableError::new(
            "INVALID_GRAPH_DELTA",
            "graph relationship type or valid interval is invalid",
        ));
    }
    let tenant = delta.tenant.as_str().to_owned();
    Ok(EdgeDocument {
        source: VertexKey {
            tenant: tenant.clone(),
            id: graph.source.as_str().to_owned(),
        },
        destination: graph.destination.as_ref().map(|destination| VertexKey {
            tenant,
            id: destination.as_str().to_owned(),
        }),
        relationship_type: graph.relationship_type.clone(),
        valid_from: graph.valid_from,
        valid_to: graph.valid_to,
        source_commit: delta.commit_seq,
    })
}

fn remove_posting<K: Ord + Clone>(
    postings: &mut BTreeMap<K, BTreeSet<EdgeKey>>,
    key: &K,
    edge: &EdgeKey,
) {
    if let Some(edges) = postings.get_mut(key) {
        edges.remove(edge);
        if edges.is_empty() {
            postings.remove(key);
        }
    }
}

fn increment_ref(references: &mut BTreeMap<VertexKey, u64>, vertex: VertexKey) {
    let count = references.entry(vertex).or_default();
    *count = count.saturating_add(1);
}

fn decrement_ref(references: &mut BTreeMap<VertexKey, u64>, vertex: &VertexKey) {
    if let Some(count) = references.get_mut(vertex) {
        if *count > 1 {
            *count -= 1;
        } else {
            references.remove(vertex);
        }
    }
}
