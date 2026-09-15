use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactBuildWorkspace, TrackedArtifactBuildWorkspace};

use super::chunk::SpillRun;
use super::record::{RecordKind, RunRecord};
use super::run::{RunEmitter, RunReader, RunRecordSource, RunSpec};

#[derive(Debug)]
pub(crate) struct VertexOrdinalRun {
    pub(crate) run: SpillRun,
    pub(crate) vertices: u64,
}

pub(crate) fn build_vertex_ordinals(
    source: &SpillRun,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
    maximum_vertices: u64,
) -> Result<VertexOrdinalRun> {
    if maximum_vertices == 0 || maximum_vertices > u64::from(u32::MAX) {
        return Err(limit("vertex ordinal bound is invalid"));
    }
    let artifact = workspace.open_scratch(source.artifact.id)?;
    if artifact.digest != source.artifact.digest || artifact.bytes != source.artifact.bytes {
        return Err(corrupt(
            "graph source run identity changed before ordinal assignment",
        ));
    }
    let reader = RunReader::open(artifact.source, spec, &source.summary)?;
    let maximum_payload_bytes = source
        .summary
        .payload_bytes
        .checked_add(
            source
                .summary
                .records
                .checked_mul(16)
                .ok_or_else(|| limit("vertex ordinal payload bound overflow"))?,
        )
        .ok_or_else(|| limit("vertex ordinal payload bound overflow"))?;
    let stream = VertexOrdinalSource {
        reader,
        next_ordinal: 0,
        maximum_vertices,
        seen_non_endpoint: false,
    };
    let mut emitter = RunEmitter::new(
        spec,
        source.summary.records.min(maximum_vertices),
        maximum_payload_bytes,
        Box::new(stream),
    )?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let summary = emitter
        .summary()
        .cloned()
        .ok_or_else(|| contract("vertex ordinal emitter returned no summary"))?;
    if artifact.bytes != summary.file_bytes || summary.records > maximum_vertices {
        return Err(contract(
            "vertex ordinal run differs from its frozen declaration",
        ));
    }
    Ok(VertexOrdinalRun {
        vertices: summary.records,
        run: SpillRun { artifact, summary },
    })
}

#[derive(Debug)]
struct VertexOrdinalSource {
    reader: RunReader,
    next_ordinal: u64,
    maximum_vertices: u64,
    seen_non_endpoint: bool,
}

impl RunRecordSource for VertexOrdinalSource {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        while let Some(record) = self.reader.next_record()? {
            if record.kind() != RecordKind::Endpoint {
                self.seen_non_endpoint = true;
                continue;
            }
            if self.seen_non_endpoint {
                return Err(corrupt(
                    "endpoint record appears after another graph run kind",
                ));
            }
            let fields = record.key_fields()?;
            let [tenant, vertex] = fields.as_slice() else {
                return Err(corrupt("endpoint key has the wrong field count"));
            };
            let tenant = text(tenant)?;
            let vertex = text(vertex)?;
            let ordinal = u32::try_from(self.next_ordinal)
                .ok()
                .filter(|_| self.next_ordinal < self.maximum_vertices)
                .ok_or_else(|| limit("vertex count exceeds configured maximum"))?;
            self.next_ordinal = self
                .next_ordinal
                .checked_add(1)
                .ok_or_else(|| limit("vertex ordinal count overflow"))?;
            return RunRecord::vertex_ordinal(tenant, vertex, ordinal).map(Some);
        }
        Ok(None)
    }
}

fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("graph run identity is not valid UTF-8"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_ORDINAL_JOIN", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::Arc;

    use cognivium_common::Digest;
    use cognivium_index_api::{
        ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ArtifactWorkspacePlan,
        ScratchArtifact, ScratchId,
    };
    use cognivium_types::CommitSeq;

    use super::*;

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start + output.len();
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
                .ok_or_else(|| contract("missing test scratch"))?;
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
                .ok_or_else(|| contract("missing test scratch"))
        }

        fn write_final(
            &mut self,
            _name: &str,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            Err(contract("final output is outside ordinal test"))
        }
    }

    fn spec() -> RunSpec {
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(4), b"config").unwrap()
    }

    fn workspace_plan() -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 16 * 1024 * 1024,
            maximum_workspace_bytes: 24 * 1024 * 1024,
            maximum_scratch_entries: 16,
            maximum_final_bytes: 8 * 1024 * 1024,
            final_file_count: 6,
        }
    }

    fn source_run(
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

    #[test]
    fn assigns_stable_global_ordinals_without_retaining_a_lookup() {
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, workspace_plan()).unwrap();
        let source = source_run(
            &mut workspace,
            vec![
                RunRecord::endpoint("tenant-b", "v-2").unwrap(),
                RunRecord::endpoint("tenant-a", "v-1").unwrap(),
                RunRecord::endpoint("tenant-a", "v-0").unwrap(),
                RunRecord::edge(
                    RecordKind::EdgeBySource,
                    "tenant-a",
                    "v-0",
                    "v-1",
                    "claim",
                    "rel",
                )
                .unwrap(),
            ],
        );
        let ordinals = build_vertex_ordinals(&source, &mut workspace, spec(), 10).unwrap();
        assert_eq!(ordinals.vertices, 3);
        let artifact = workspace.open_scratch(ordinals.run.artifact.id).unwrap();
        let mut reader = RunReader::open(artifact.source, spec(), &ordinals.run.summary).unwrap();
        let mut observed = Vec::new();
        while let Some(record) = reader.next_record().unwrap() {
            let key = record.key_fields().unwrap();
            let value = record.value_fields().unwrap();
            observed.push((
                text(key[0]).unwrap().to_owned(),
                text(key[1]).unwrap().to_owned(),
                u32::from_be_bytes(value[0].try_into().unwrap()),
            ));
        }
        assert_eq!(
            observed,
            vec![
                ("tenant-a".into(), "v-0".into(), 0),
                ("tenant-a".into(), "v-1".into(), 1),
                ("tenant-b".into(), "v-2".into(), 2),
            ]
        );
    }

    #[test]
    fn vertex_limit_fails_before_a_valid_output_is_published() {
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, workspace_plan()).unwrap();
        let source = source_run(
            &mut workspace,
            vec![
                RunRecord::endpoint("tenant", "a").unwrap(),
                RunRecord::endpoint("tenant", "b").unwrap(),
            ],
        );
        assert!(build_vertex_ordinals(&source, &mut workspace, spec(), 1).is_err());
        assert_eq!(workspace.usage().scratch_current_entries, 1);
    }
}
