use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{ArtifactBuildWorkspace, TrackedArtifactBuildWorkspace};

use super::chunk::SpillRun;
use super::record::RecordKind;
use super::run::{RunReader, RunSpec};

const PROOF_DOMAIN: &[u8] = b"cognivium.graph-analytics.topology-proof.v2\0";
const EDGE_DOMAIN: &[u8] = b"cognivium.graph-analytics.topology-edge.v2\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MultisetProof {
    records: u64,
    degree_sum: u64,
    sum: [u64; 4],
    xor: [u64; 4],
}

/// Proves that the source-ordered CSR stream and destination-ordered CSC
/// stream contain the same Claim edge multiset before either can be finalized.
/// The proof is order independent because the two valid physical orders differ.
pub(crate) fn prove_topology(
    forward: Option<&SpillRun>,
    reverse: Option<&SpillRun>,
    expected_edges: u64,
    vertices: u64,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
) -> Result<Digest> {
    if vertices > u64::from(u32::MAX) {
        return Err(limit("topology vertex count exceeds ordinal space"));
    }
    if forward.is_some() != reverse.is_some() || (expected_edges == 0) != forward.is_none() {
        return Err(corrupt(
            "forward and reverse topology presence differs from edge count",
        ));
    }

    let forward_proof = scan(
        forward,
        RecordKind::ForwardOrdinal,
        expected_edges,
        vertices,
        workspace,
        spec,
    )?;
    let reverse_proof = scan(
        reverse,
        RecordKind::ReverseOrdinal,
        expected_edges,
        vertices,
        workspace,
        spec,
    )?;
    if forward_proof != reverse_proof {
        return Err(corrupt(
            "forward and reverse topology edge multisets are not symmetric",
        ));
    }

    let mut hasher = blake3::Hasher::new();
    hasher.update(PROOF_DOMAIN);
    hasher.update(&spec.snapshot.0.to_le_bytes());
    hasher.update(&spec.config_digest);
    hasher.update(&vertices.to_le_bytes());
    hasher.update(&expected_edges.to_le_bytes());
    update_accumulator(&mut hasher, forward_proof);
    update_run(&mut hasher, forward);
    update_run(&mut hasher, reverse);
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

fn scan(
    run: Option<&SpillRun>,
    direction: RecordKind,
    expected_edges: u64,
    vertices: u64,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
) -> Result<MultisetProof> {
    let Some(run) = run else {
        return Ok(MultisetProof {
            records: 0,
            degree_sum: 0,
            sum: [0; 4],
            xor: [0; 4],
        });
    };
    let artifact = workspace.open_scratch(run.artifact.id)?;
    if artifact.digest != run.artifact.digest || artifact.bytes != run.artifact.bytes {
        return Err(corrupt("topology run identity changed before proof"));
    }
    let mut reader = RunReader::open(artifact.source, spec, &run.summary)?;
    let mut proof = MultisetProof {
        records: 0,
        degree_sum: 0,
        sum: [0; 4],
        xor: [0; 4],
    };
    let mut group: Option<(Vec<u8>, u32)> = None;
    let mut group_degree = 0_u64;

    while let Some(record) = reader.next_record()? {
        if record.kind() != direction {
            return Err(corrupt("topology run contains another record kind"));
        }
        let key = record.key_fields()?;
        let value = record.value_fields()?;
        let ([tenant, first, second, claim], [source, destination]) =
            (key.as_slice(), value.as_slice())
        else {
            return Err(corrupt("topology ordinal record field count differs"));
        };
        if tenant.is_empty() || claim.is_empty() {
            return Err(corrupt("topology tenant or Claim identity is empty"));
        }
        let source = ordinal(source)?;
        let destination = ordinal(destination)?;
        let first = ordinal(first)?;
        let second = ordinal(second)?;
        let expected_order = match direction {
            RecordKind::ForwardOrdinal => (source, destination),
            RecordKind::ReverseOrdinal => (destination, source),
            _ => return Err(contract("topology proof direction is invalid")),
        };
        if (first, second) != expected_order {
            return Err(corrupt(
                "topology key order differs from its canonical ordinal payload",
            ));
        }
        if u64::from(source) >= vertices || u64::from(destination) >= vertices {
            return Err(corrupt("topology edge ordinal exceeds vertex fence"));
        }

        let primary = expected_order.0;
        match group.as_ref() {
            Some((current_tenant, current_primary))
                if current_tenant.as_slice() == *tenant && *current_primary == primary =>
            {
                group_degree = checked_add(group_degree, 1)?;
            }
            Some(_) => {
                proof.degree_sum = checked_add(proof.degree_sum, group_degree)?;
                group = Some((tenant.to_vec(), primary));
                group_degree = 1;
            }
            None => {
                group = Some((tenant.to_vec(), primary));
                group_degree = 1;
            }
        }
        proof.records = checked_add(proof.records, 1)?;
        let digest = edge_digest(tenant, source, destination, claim);
        accumulate(&mut proof, digest);
    }
    proof.degree_sum = checked_add(proof.degree_sum, group_degree)?;
    if proof.records != expected_edges || proof.degree_sum != expected_edges {
        return Err(corrupt(
            "topology record or degree sum differs from frozen edge count",
        ));
    }
    Ok(proof)
}

fn ordinal(bytes: &[u8]) -> Result<u32> {
    let bytes: [u8; 4] = bytes
        .try_into()
        .map_err(|_| corrupt("topology ordinal width differs"))?;
    Ok(u32::from_be_bytes(bytes))
}

fn edge_digest(tenant: &[u8], source: u32, destination: u32, claim: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(EDGE_DOMAIN);
    update_bytes(&mut hasher, tenant);
    hasher.update(&source.to_le_bytes());
    hasher.update(&destination.to_le_bytes());
    update_bytes(&mut hasher, claim);
    *hasher.finalize().as_bytes()
}

fn accumulate(proof: &mut MultisetProof, digest: [u8; 32]) {
    let mut carry = 0_u128;
    for lane in 0..4 {
        let start = lane * 8;
        let word = u64::from_le_bytes(digest[start..start + 8].try_into().expect("fixed digest"));
        proof.xor[lane] ^= word;
        let total = u128::from(proof.sum[lane]) + u128::from(word) + carry;
        proof.sum[lane] = total as u64;
        carry = total >> 64;
    }
}

fn update_accumulator(hasher: &mut blake3::Hasher, proof: MultisetProof) {
    hasher.update(&proof.records.to_le_bytes());
    hasher.update(&proof.degree_sum.to_le_bytes());
    for lane in proof.sum.into_iter().chain(proof.xor) {
        hasher.update(&lane.to_le_bytes());
    }
}

fn update_run(hasher: &mut blake3::Hasher, run: Option<&SpillRun>) {
    match run {
        Some(run) => {
            hasher.update(&[1]);
            update_bytes(hasher, run.artifact.digest.algorithm.as_bytes());
            update_bytes(hasher, run.artifact.digest.value.as_bytes());
            hasher.update(&run.artifact.bytes.to_le_bytes());
            hasher.update(&run.summary.records.to_le_bytes());
            hasher.update(&run.summary.payload_digest);
        }
        None => {
            hasher.update(&[0]);
        }
    }
}

fn update_bytes(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

fn checked_add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("topology proof counter overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_TOPOLOGY_PROOF", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::Arc;

    use cognivium_index_api::{
        ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter,
        ArtifactWorkspacePlan, ScratchArtifact, ScratchId,
    };
    use cognivium_types::CommitSeq;

    use super::super::record::RunRecord;
    use super::super::run::RunEmitter;
    use super::*;

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    #[derive(Debug, Default)]
    struct MemoryWorkspace {
        next: u64,
        values: BTreeMap<ScratchId, Vec<u8>>,
    }

    impl ArtifactBuildWorkspace for MemoryWorkspace {
        fn write_scratch(
            &mut self,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ScratchArtifact> {
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes)?;
            self.next += 1;
            let id = ScratchId::from_workspace(self.next);
            self.values.insert(id, bytes.clone());
            Ok(ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
                source: Arc::new(Bytes(bytes)),
            })
        }

        fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
            let bytes = self
                .values
                .get(&id)
                .ok_or_else(|| contract("missing proof test scratch"))?;
            Ok(ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(bytes),
                source: Arc::new(Bytes(bytes.clone())),
            })
        }

        fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
            self.values
                .remove(&id)
                .map(|_| ())
                .ok_or_else(|| contract("missing proof test scratch"))
        }

        fn write_final(
            &mut self,
            _name: &str,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            Err(contract("final output is outside proof test"))
        }
    }

    fn spec() -> RunSpec {
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(9), b"proof-config").unwrap()
    }

    fn run(
        workspace: &mut TrackedArtifactBuildWorkspace<'_>,
        mut records: Vec<RunRecord>,
    ) -> SpillRun {
        records.sort_unstable();
        let mut emitter = RunEmitter::from_records(spec(), records).unwrap();
        let artifact = workspace.write_scratch(&mut emitter).unwrap();
        SpillRun {
            artifact,
            summary: emitter.summary().unwrap().clone(),
        }
    }

    fn tracked<'a>(inner: &'a mut MemoryWorkspace) -> TrackedArtifactBuildWorkspace<'a> {
        TrackedArtifactBuildWorkspace::new(
            inner,
            ArtifactWorkspacePlan {
                maximum_scratch_bytes: 16 * 1024 * 1024,
                maximum_workspace_bytes: 24 * 1024 * 1024,
                maximum_scratch_entries: 8,
                maximum_final_bytes: 8 * 1024 * 1024,
                final_file_count: 6,
            },
        )
        .unwrap()
    }

    #[test]
    fn symmetric_multiedges_and_self_loop_have_one_stable_proof() {
        let mut inner = MemoryWorkspace::default();
        let mut workspace = tracked(&mut inner);
        let forward = run(
            &mut workspace,
            vec![
                RunRecord::ordinal_edge(RecordKind::ForwardOrdinal, "t", 0, 1, "c1").unwrap(),
                RunRecord::ordinal_edge(RecordKind::ForwardOrdinal, "t", 0, 1, "c2").unwrap(),
                RunRecord::ordinal_edge(RecordKind::ForwardOrdinal, "t", 1, 1, "c3").unwrap(),
            ],
        );
        let reverse = run(
            &mut workspace,
            vec![
                RunRecord::ordinal_edge(RecordKind::ReverseOrdinal, "t", 1, 1, "c3").unwrap(),
                RunRecord::ordinal_edge(RecordKind::ReverseOrdinal, "t", 0, 1, "c2").unwrap(),
                RunRecord::ordinal_edge(RecordKind::ReverseOrdinal, "t", 0, 1, "c1").unwrap(),
            ],
        );
        let first =
            prove_topology(Some(&forward), Some(&reverse), 3, 2, &workspace, spec()).unwrap();
        let second =
            prove_topology(Some(&forward), Some(&reverse), 3, 2, &workspace, spec()).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn asymmetric_or_out_of_fence_topology_fails_closed() {
        let mut inner = MemoryWorkspace::default();
        let mut workspace = tracked(&mut inner);
        let forward = run(
            &mut workspace,
            vec![RunRecord::ordinal_edge(RecordKind::ForwardOrdinal, "t", 0, 1, "c").unwrap()],
        );
        let reverse = run(
            &mut workspace,
            vec![RunRecord::ordinal_edge(RecordKind::ReverseOrdinal, "t", 0, 2, "c").unwrap()],
        );
        let asymmetric =
            prove_topology(Some(&forward), Some(&reverse), 1, 3, &workspace, spec()).unwrap_err();
        assert_eq!(asymmetric.code, "GRAPH_ANALYTICS_TOPOLOGY_PROOF");

        let out_of_fence =
            prove_topology(Some(&forward), Some(&reverse), 1, 1, &workspace, spec()).unwrap_err();
        assert_eq!(out_of_fence.code, "GRAPH_ANALYTICS_TOPOLOGY_PROOF");
    }

    #[test]
    fn empty_topology_is_explicit_and_bound_to_vertex_count() {
        let mut inner = MemoryWorkspace::default();
        let workspace = tracked(&mut inner);
        let one = prove_topology(None, None, 0, 1, &workspace, spec()).unwrap();
        let two = prove_topology(None, None, 0, 2, &workspace, spec()).unwrap();
        assert_ne!(one, two);
        let error = prove_topology(None, None, 1, 1, &workspace, spec()).unwrap_err();
        assert_eq!(error.code, "GRAPH_ANALYTICS_TOPOLOGY_PROOF");
    }
}
