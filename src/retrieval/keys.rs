//! Complete the small indexed candidate set for the independent entity channel.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_types::Domain;

const MAX_KEYS: usize = 256;

pub(crate) trait ClaimSource {
    fn memory(&self) -> &SharedMemoryBudget;
    fn visible(&self) -> Vec<&Claim>;
    /// Some appends distinct point reads. None replaces them with a full scan.
    /// False means the provider does not support points and did no work.
    fn load(&mut self, keys: Option<&[String]>) -> Result<bool>;
}

impl RetrievalIndexes<'_> {
    pub(super) fn graph_ready(self, snapshot: u64) -> bool {
        self.graph.is_some_and(|graph| {
            graph
                .descriptor()
                .capabilities
                .queries
                .contains(&QueryCapability::GraphExpand)
                && graph.watermark().delta_seq == CommitSeq(snapshot)
        })
    }

    pub(super) fn supports_keys(self, request: &RetrievalRequest, snapshot: u64) -> bool {
        request.max_candidates <= MAX_KEYS
            && self.text.is_some_and(|index| {
                let d = index.descriptor();
                d.id.as_str() == "claim-current"
                    && d.provider.as_str() == "builtin.memory.hybrid"
                    && d.domain == Domain::Claim
                    && d.capabilities.queries.contains(&QueryCapability::Exact)
                    && index.watermark().delta_seq == CommitSeq(snapshot)
            })
            && (request.query_vector.is_empty()
                || self
                    .vector
                    .is_some_and(|index| index.watermark().delta_seq == CommitSeq(snapshot)))
            && (request.max_hops == 0 || self.graph_ready(snapshot))
    }
}

pub(super) struct Keys {
    pub(super) ids: Vec<String>,
    _owner: MemoryReservation,
}

impl Keys {
    // Only the built-in synchronous posting lists guarantee all-or-error.
    // Never widen the text/vector score filter with exact entity matches.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn plan(
        indexes: RetrievalIndexes<'_>,
        tenant: &str,
        request: &RetrievalRequest,
        indexed: &HashSet<String>,
        snapshot: u64,
        work: &mut IndexWorkBudget,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
    ) -> Option<Self> {
        // Even an empty ranked channel still requires both complete exact
        // lookups and a final watermark check before we may skip the scan.
        if indexed.len() > MAX_KEYS || work.remaining() < 2 * MAX_KEYS {
            return None;
        }
        let index = indexes.text?;
        let tenant = TenantId::parse(tenant).ok()?;
        // Pay the maximum ResourceId size plus container overhead for each
        // temporary posting, its scores, the pending union and graph additions.
        let cap = request.max_candidates.clamp(16, MAX_KEYS);
        let owner = memory
            .reserve((indexed.len() + 4 * cap) * (4096 + 512))
            .ok()?;
        let mut ids = Vec::with_capacity(indexed.len() + 2 * cap);
        ids.extend(indexed.iter().cloned());
        for field in ["subject", "object_resource_id"] {
            let result = work
                .execute_bounded(cap, 0, deadline, |budget| {
                    index.search(
                        &IndexQuery::Exact {
                            tenant: tenant.clone(),
                            field: field.into(),
                            value: request.query.clone(),
                            snapshot: CommitSeq(snapshot),
                        },
                        budget,
                    )
                })
                .ok()?;
            validate_candidate_set(index, &result, snapshot).ok()?;
            ids.extend(result.ids.iter().map(|id| id.as_str().to_owned()));
        }
        // The memory provider can advance between individual searches.
        if !indexes.supports_keys(request, snapshot) {
            return None;
        }
        ids.sort_unstable();
        ids.dedup();
        (ids.len() <= MAX_KEYS).then_some(Self { ids, _owner: owner })
    }

    pub(super) fn complete_graph(
        &self,
        source: &mut dyn ClaimSource,
        graph: &[String],
    ) -> Result<()> {
        let mut additional = graph
            .iter()
            .filter(|id| self.ids.binary_search(id).is_err())
            .cloned()
            .collect::<Vec<_>>();
        additional.sort_unstable();
        additional.dedup();
        if !additional.is_empty() && !source.load(Some(&additional))? {
            source.load(None)?;
        }
        Ok(())
    }
}
