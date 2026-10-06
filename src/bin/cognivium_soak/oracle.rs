use cognivium_graph_analytics_api::GraphAnalyticsResponse;
use cogniviumdb::engine::MetricsSnapshot;
use cogniviumdb::model::{
    EvidenceBundle, IngestResponse, ManagedWriteResponse, MemorySearchResponse,
    MemoryTtlReapResponse, ObservationStatus, QueryResponse,
};

use crate::error::Result;
use crate::identity::BusinessIdentity;
use crate::window_program::PlannedMutation;

#[derive(Debug)]
pub struct WindowOracle {
    oracle: blake3::Hasher,
    distribution: blake3::Hasher,
}

impl WindowOracle {
    pub fn new(request_digest: [u8; 32]) -> Self {
        let mut oracle = blake3::Hasher::new();
        oracle.update(b"cognivium-soak-window-oracle-v1");
        oracle.update(&request_digest);
        let mut distribution = blake3::Hasher::new();
        distribution.update(b"cognivium-soak-result-distribution-v1");
        distribution.update(&request_digest);
        Self {
            oracle,
            distribution,
        }
    }

    pub fn ingest(&mut self, identity: &BusinessIdentity, response: &IngestResponse) {
        self.oracle.update(b"ingest");
        self.oracle.update(&identity.digest());
        self.oracle.update(&response.commit_seq.to_le_bytes());
        self.oracle.update(&[status_tag(response.status)]);
        self.oracle
            .update(&(response.claim_ids.len() as u64).to_le_bytes());
        for claim in &response.claim_ids {
            put_bytes(&mut self.oracle, claim.as_bytes());
        }
        self.count(b"ingest_claims", response.claim_ids.len() as u64);
    }

    pub fn planned_ingest(&mut self, mutation: &PlannedMutation, response: &IngestResponse) {
        self.oracle.update(b"planned-ingest");
        self.oracle.update(&mutation.identity_digest);
        self.oracle.update(&response.commit_seq.to_le_bytes());
        self.oracle.update(&[status_tag(response.status)]);
        self.oracle
            .update(&(response.claim_ids.len() as u64).to_le_bytes());
        for claim in &response.claim_ids {
            put_bytes(&mut self.oracle, claim.as_bytes());
        }
        self.count(b"planned_ingest_claims", response.claim_ids.len() as u64);
    }

    pub fn managed_write(
        &mut self,
        kind: &[u8],
        mutation: &PlannedMutation,
        response: &ManagedWriteResponse,
    ) {
        self.oracle.update(b"managed-write");
        put_bytes(&mut self.oracle, kind);
        self.oracle.update(&mutation.identity_digest);
        put_bytes(&mut self.oracle, response.id.as_bytes());
        self.oracle.update(&response.version.to_le_bytes());
        self.oracle.update(&response.commit_seq.to_le_bytes());
        self.oracle.update(&[u8::from(response.idempotent_replay)]);
        self.count(kind, 1);
    }

    pub fn memory_search(&mut self, kind: &[u8], response: &MemorySearchResponse) -> Result<()> {
        self.oracle.update(b"memory-search");
        put_bytes(&mut self.oracle, kind);
        self.oracle.update(&response.snapshot_seq.to_le_bytes());
        self.oracle.update(&response.effective_at.to_le_bytes());
        for record in &response.records {
            let bytes = serde_json::to_vec(record)?;
            put_bytes(&mut self.oracle, &bytes);
        }
        self.count(kind, response.records.len() as u64);
        Ok(())
    }

    pub fn memory_ttl_batch(
        &mut self,
        mutation: &PlannedMutation,
        response: &MemoryTtlReapResponse,
    ) {
        self.oracle.update(b"memory-ttl-batch");
        self.oracle.update(&mutation.identity_digest);
        put_bytes(&mut self.oracle, response.batch_id.as_bytes());
        put_bytes(&mut self.oracle, response.request_digest.as_bytes());
        put_bytes(&mut self.oracle, response.candidate_digest.as_bytes());
        self.oracle.update(&response.cutoff.to_le_bytes());
        self.oracle.update(&response.commit_seq.to_le_bytes());
        self.oracle.update(
            &u64::try_from(response.reaped)
                .unwrap_or(u64::MAX)
                .to_le_bytes(),
        );
        self.count(
            b"memory_ttl_reaped",
            u64::try_from(response.reaped).unwrap_or(u64::MAX),
        );
    }

    pub fn query(&mut self, kind: &[u8], response: &QueryResponse) -> Result<()> {
        self.oracle.update(b"query");
        put_bytes(&mut self.oracle, kind);
        self.oracle.update(&response.snapshot_seq.to_le_bytes());
        self.oracle.update(&response.valid_time.to_le_bytes());
        for row in &response.rows {
            let bytes = serde_json::to_vec(row)?;
            put_bytes(&mut self.oracle, &bytes);
        }
        self.count(kind, response.rows.len() as u64);
        Ok(())
    }

    pub fn retrieval(&mut self, response: &EvidenceBundle) {
        self.retrieval_kind(b"retrieval", response);
    }

    pub fn graph_retrieval(&mut self, response: &EvidenceBundle) {
        self.retrieval_kind(b"graph-retrieval", response);
    }

    pub fn saturated_graph(&mut self, proof: Option<crate::workload::SaturatedGraphProof>) {
        if let Some(proof) = proof {
            self.oracle.update(b"saturated-graph-proof-v1\0");
            self.oracle.update(&proof.digest());
            self.count(b"saturated_graph_claims", proof.count());
        }
    }

    pub fn graph_analytics(&mut self, response: &GraphAnalyticsResponse) -> Result<()> {
        self.oracle.update(b"graph-analytics");
        put_bytes(
            &mut self.oracle,
            response.metadata.algorithm.id.as_str().as_bytes(),
        );
        self.oracle
            .update(&response.result_generation.0.to_le_bytes());
        self.oracle
            .update(&response.metadata.source_generation.0.to_le_bytes());
        self.oracle
            .update(&response.metadata.source_snapshot.0.to_le_bytes());
        for row in &response.rows {
            put_bytes(&mut self.oracle, &serde_json::to_vec(row)?);
        }
        self.count(b"graph_analytics_rows", response.rows.len() as u64);
        Ok(())
    }

    pub fn graph_analytics_stale(
        &mut self,
        generation: u64,
        runtime_watermark: u64,
        trigger_sequence: u64,
    ) {
        self.oracle.update(b"graph-analytics-stale");
        self.oracle.update(&generation.to_le_bytes());
        self.oracle.update(&runtime_watermark.to_le_bytes());
        self.oracle.update(&trigger_sequence.to_le_bytes());
        self.count(b"graph_analytics_stale", 1);
    }

    fn retrieval_kind(&mut self, kind: &[u8], response: &EvidenceBundle) {
        self.oracle.update(kind);
        self.oracle.update(&response.snapshot_seq.to_le_bytes());
        if let Some(generation) = response.trace.sparse_index_generation {
            self.oracle.update(b"learned-sparse-generation-v1\0");
            self.oracle.update(&generation.to_le_bytes());
            match response.trace.sparse_index_watermark {
                Some(watermark) => {
                    self.oracle.update(&[1]);
                    self.oracle.update(&watermark.to_le_bytes());
                }
                None => {
                    self.oracle.update(&[0]);
                }
            }
            self.oracle
                .update(&(response.trace.sparse_candidates as u64).to_le_bytes());
        }
        let mut facts = response
            .facts
            .iter()
            .map(|fact| {
                let mut channels = fact.channels.clone();
                channels.sort();
                (fact.claim.id.clone(), fact.score.to_bits(), channels)
            })
            .collect::<Vec<_>>();
        facts.sort();
        for (claim, score, channels) in &facts {
            put_bytes(&mut self.oracle, claim.as_bytes());
            self.oracle.update(&score.to_le_bytes());
            for channel in channels {
                put_bytes(&mut self.oracle, channel.as_bytes());
            }
        }
        self.count(kind, facts.len() as u64);
        self.count(b"retrieval_evidence", response.evidence.len() as u64);
    }

    pub fn maintenance(&mut self, kind: &[u8], commit_seq: u64, cardinality: u64) {
        self.oracle.update(b"maintenance");
        put_bytes(&mut self.oracle, kind);
        self.oracle.update(&commit_seq.to_le_bytes());
        self.oracle.update(&cardinality.to_le_bytes());
        self.count(kind, cardinality);
    }

    pub fn finish(self) -> ([u8; 32], [u8; 32]) {
        (
            *self.oracle.finalize().as_bytes(),
            *self.distribution.finalize().as_bytes(),
        )
    }

    fn count(&mut self, kind: &[u8], value: u64) {
        put_bytes(&mut self.distribution, kind);
        self.distribution.update(&value.to_le_bytes());
    }
}

pub fn metrics_digest(metrics: &MetricsSnapshot) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-soak-stable-metrics-v1");
    for value in [
        metrics.commit_seq,
        metrics.observations as u64,
        metrics.claims as u64,
        metrics.evidence as u64,
        metrics.storage_head,
        metrics.storage_base_watermark,
        metrics.storage_durable_delta_watermark,
        metrics.index_delta_seq,
        metrics.claim_index_generation,
        metrics.claim_vector_index_delta_seq,
        metrics.claim_vector_index_generation,
        metrics.claim_graph_index_delta_seq,
        metrics.claim_graph_index_generation,
        metrics.resource_index_delta_seq,
        metrics.resource_index_generation,
    ] {
        hasher.update(&value.to_le_bytes());
    }
    hasher.update(&[u8::from(metrics.ready), u8::from(metrics.writable)]);
    *hasher.finalize().as_bytes()
}

fn status_tag(status: ObservationStatus) -> u8 {
    match status {
        ObservationStatus::Committed => 1,
        ObservationStatus::ReviewRequired => 2,
        ObservationStatus::Rejected => 3,
        ObservationStatus::Expired => 4,
    }
}

fn put_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}
