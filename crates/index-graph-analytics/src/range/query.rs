use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::AnalyticsResultRow;
use cognivium_types::ResourceId;

use super::results::{ResultRangeReader, ResultReadBudget, ResultReadReceipt};
use super::vertices::{VertexRangeReader, VertexReadBudget, VertexReadReceipt};
use crate::format_v2::results::memberships::MembershipRow;
use crate::format_v2::results::root::ResultRowKind;
use crate::format_v2::results::scores::ScoreRow;
use crate::format_v2::vertices::VertexIdentity;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResolvedReadBudget {
    pub(crate) results: ResultReadBudget,
    pub(crate) vertices: VertexReadBudget,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ResolvedReadReceipt {
    pub(crate) results: ResultReadReceipt,
    pub(crate) vertices: VertexReadReceipt,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ResolvedWindow {
    pub(crate) rows: Vec<AnalyticsResultRow>,
    pub(crate) next_offset: Option<u64>,
    pub(crate) receipt: ResolvedReadReceipt,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ResolvedResultReader<'a> {
    results: &'a ResultRangeReader,
    vertices: &'a VertexRangeReader,
}

impl<'a> ResolvedResultReader<'a> {
    pub(crate) const fn new(
        results: &'a ResultRangeReader,
        vertices: &'a VertexRangeReader,
    ) -> Self {
        Self { results, vertices }
    }

    pub(crate) fn read_scores(
        &self,
        job: &str,
        tenant: &str,
        offset: u64,
        limit: u64,
        budget: ResolvedReadBudget,
    ) -> Result<ResolvedWindow> {
        let window = self.results.read_scores(
            job,
            tenant,
            ResultRowKind::VertexScore,
            offset,
            limit,
            budget.results,
        )?;
        let next_offset = window.next_offset;
        let result_receipt = window.receipt;
        let ordinals = window
            .rows
            .iter()
            .map(|row| match row {
                ScoreRow::Vertex { ordinal, .. } => Ok(*ordinal),
                ScoreRow::Similarity { .. } => Err(corrupt("similarity row reached score query")),
            })
            .collect::<Result<Vec<_>>>()?;
        let (identities, vertices) = self.identities(ordinals, tenant, budget.vertices)?;
        let rows = window
            .rows
            .into_iter()
            .map(|row| match row {
                ScoreRow::Vertex { ordinal, value } => Ok(AnalyticsResultRow::Score {
                    vertex: resource(identity(&identities, ordinal)?)?,
                    value,
                }),
                ScoreRow::Similarity { .. } => Err(corrupt("similarity row reached score query")),
            })
            .collect::<Result<Vec<_>>>()?;
        resolved(next_offset, result_receipt, rows, vertices)
    }

    pub(crate) fn read_similarities(
        &self,
        job: &str,
        tenant: &str,
        offset: u64,
        limit: u64,
        budget: ResolvedReadBudget,
    ) -> Result<ResolvedWindow> {
        let window = self.results.read_scores(
            job,
            tenant,
            ResultRowKind::Similarity,
            offset,
            limit,
            budget.results,
        )?;
        let next_offset = window.next_offset;
        let result_receipt = window.receipt;
        let mut ordinals = Vec::new();
        ordinals
            .try_reserve_exact(window.rows.len().saturating_mul(2))
            .map_err(|_| limit_error("similarity identity ordinal allocation failed"))?;
        for row in &window.rows {
            match row {
                ScoreRow::Similarity { left, right, .. } => {
                    ordinals.push(*left);
                    ordinals.push(*right);
                }
                ScoreRow::Vertex { .. } => {
                    return Err(corrupt("vertex score row reached similarity query"));
                }
            }
        }
        let (identities, vertices) = self.identities(ordinals, tenant, budget.vertices)?;
        let rows = window
            .rows
            .into_iter()
            .map(|row| match row {
                ScoreRow::Similarity {
                    left, right, value, ..
                } => Ok(AnalyticsResultRow::Similarity {
                    left: resource(identity(&identities, left)?)?,
                    right: resource(identity(&identities, right)?)?,
                    value,
                }),
                ScoreRow::Vertex { .. } => {
                    Err(corrupt("vertex score row reached similarity query"))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        resolved(next_offset, result_receipt, rows, vertices)
    }

    pub(crate) fn read_memberships(
        &self,
        job: &str,
        tenant: &str,
        offset: u64,
        limit: u64,
        budget: ResolvedReadBudget,
    ) -> Result<ResolvedWindow> {
        let window = self
            .results
            .read_memberships(job, tenant, offset, limit, budget.results)?;
        let next_offset = window.next_offset;
        let result_receipt = window.receipt;
        let mut ordinals = Vec::new();
        ordinals
            .try_reserve_exact(window.rows.len().saturating_mul(2))
            .map_err(|_| limit_error("membership identity ordinal allocation failed"))?;
        for row in &window.rows {
            ordinals.push(row.ordinal);
            ordinals.push(row.community);
        }
        let (identities, vertices) = self.identities(ordinals, tenant, budget.vertices)?;
        let rows = window
            .rows
            .into_iter()
            .map(|MembershipRow { ordinal, community }| {
                Ok(AnalyticsResultRow::Membership {
                    vertex: resource(identity(&identities, ordinal)?)?,
                    community: resource(identity(&identities, community)?)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        resolved(next_offset, result_receipt, rows, vertices)
    }

    fn identities(
        &self,
        mut ordinals: Vec<u32>,
        tenant: &str,
        budget: VertexReadBudget,
    ) -> Result<(Vec<VertexIdentity>, VertexReadReceipt)> {
        ordinals.sort_unstable();
        ordinals.dedup();
        let (identities, receipt) = self.vertices.read_identities(&ordinals, budget)?;
        if identities.iter().any(|identity| identity.tenant != tenant) {
            return Err(corrupt("result identity crosses tenant boundary"));
        }
        Ok((identities, receipt))
    }
}

fn identity(identities: &[VertexIdentity], ordinal: u32) -> Result<&VertexIdentity> {
    let index = identities
        .binary_search_by_key(&ordinal, |identity| identity.ordinal)
        .map_err(|_| corrupt("result ordinal has no resolved identity"))?;
    Ok(&identities[index])
}

fn resource(identity: &VertexIdentity) -> Result<ResourceId> {
    ResourceId::parse(&identity.vertex)
        .map_err(|_| corrupt("resolved vertex identity is not a valid resource ID"))
}

fn resolved(
    next_offset: Option<u64>,
    result_receipt: ResultReadReceipt,
    rows: Vec<AnalyticsResultRow>,
    vertices: VertexReadReceipt,
) -> Result<ResolvedWindow> {
    if rows.len() as u64 != result_receipt.returned_rows {
        return Err(corrupt("resolved result count differs from result window"));
    }
    Ok(ResolvedWindow {
        rows,
        next_offset,
        receipt: ResolvedReadReceipt {
            results: result_receipt,
            vertices,
        },
    })
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_RESULT_IDENTITY", message)
}

fn limit_error(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}
