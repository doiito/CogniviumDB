use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, TrackedArtifactBuildWorkspace,
};
use cognivium_page_codec::PageCodecRuntime;

use super::final_control::FinalFileControl;
use crate::format_v2::envelope::FileKind;
use crate::format_v2::file::{V2FileEmitter, V2FileReader, V2ReadReceipt};
use crate::format_v2::results::root::{ResultFileKind, decode_root as decode_result_root};
use crate::format_v2::topology::decode_root as decode_topology_root;
use crate::format_v2::vertices::decode_root as decode_vertex_root;
use crate::paged::PagedAnalyticsConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FinalSemantic {
    Vertices { vertices: u64 },
    Topology { vertices: u64, edges: u64 },
    Scores { vertices: u64, rows: u64 },
    Memberships { vertices: u64, rows: u64 },
}

#[derive(Debug)]
pub(crate) struct VerifiedFinalFile {
    pub(crate) control: FinalFileControl,
    pub(crate) source: Arc<dyn ArtifactByteSource>,
    pub(crate) full_readback: V2ReadReceipt,
    pub(crate) root_readback: V2ReadReceipt,
    pub(crate) semantic: FinalSemantic,
}

pub(crate) fn write_verified_v2_file(
    name: &str,
    emitter: &mut V2FileEmitter,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    config: &PagedAnalyticsConfig,
    codecs: PageCodecRuntime,
) -> Result<VerifiedFinalFile> {
    let plan = emitter.plan();
    let file = workspace.write_final(name, emitter)?;
    if file.bytes != plan.file_bytes {
        return Err(contract(
            "final v2 file bytes differ from the two-pass file plan",
        ));
    }
    let reopened = workspace.open_final(name)?;
    if reopened.metadata != file || reopened.source.len() != file.bytes {
        return Err(contract("reopened final v2 file identity changed"));
    }
    let reader = V2FileReader::open(reopened.source.clone(), plan.header.spec)?;
    if reader.header != plan.header
        || reader.footer.file_bytes != plan.file_bytes
        || reader.footer.root_digest != plan.root_digest
    {
        return Err(corrupt(
            "reopened final v2 header, footer, or root differs from its plan",
        ));
    }
    let full_readback = reader.verify_all(codecs.clone(), config.layout.maximum_extent_bytes)?;
    if full_readback.checked_pages != plan.header.layout.page_count
        || full_readback.records != plan.header.layout.record_count
    {
        return Err(corrupt(
            "final v2 full readback totals differ from its plan",
        ));
    }
    let (root, root_readback) = reader.read_root(
        codecs,
        config.layout.maximum_extent_bytes,
        config.layout.maximum_root_bytes,
    )?;
    let semantic = decode_semantic(
        plan.header.spec.kind,
        &root,
        config.layout.maximum_root_bytes,
        plan.header.layout.root_offset,
        plan.header.layout.record_count,
    )?;
    let control = FinalFileControl::from_readback(name, &file, plan, reader.footer.content_digest)?;
    Ok(VerifiedFinalFile {
        control,
        source: reopened.source,
        full_readback,
        root_readback,
        semantic,
    })
}

fn decode_semantic(
    kind: FileKind,
    root: &[u8],
    maximum_root_bytes: u32,
    root_offset: u64,
    records: u64,
) -> Result<FinalSemantic> {
    match kind {
        FileKind::Vertices => {
            let root = decode_vertex_root(root, maximum_root_bytes, root_offset)?;
            if root.vertices != records {
                return Err(corrupt("vertex root differs from final record total"));
            }
            Ok(FinalSemantic::Vertices {
                vertices: root.vertices,
            })
        }
        FileKind::Topology => {
            let root = decode_topology_root(root, maximum_root_bytes, root_offset)?;
            if root.edges.checked_mul(2) != Some(records) {
                return Err(corrupt("topology root differs from final record total"));
            }
            Ok(FinalSemantic::Topology {
                vertices: root.vertices,
                edges: root.edges,
            })
        }
        FileKind::Scores | FileKind::Memberships => {
            let file = if kind == FileKind::Scores {
                ResultFileKind::Scores
            } else {
                ResultFileKind::Memberships
            };
            let root = decode_result_root(file, root, maximum_root_bytes, root_offset)?;
            let rows = root.routes.iter().try_fold(0_u64, |total, route| {
                total
                    .checked_add(u64::from(route.record_count))
                    .ok_or_else(|| corrupt("result root row total overflows"))
            })?;
            if rows != records {
                return Err(corrupt("result root differs from final record total"));
            }
            if kind == FileKind::Scores {
                Ok(FinalSemantic::Scores {
                    vertices: root.vertices,
                    rows,
                })
            } else {
                Ok(FinalSemantic::Memberships {
                    vertices: root.vertices,
                    rows,
                })
            }
        }
        FileKind::WeightedLevel => Err(contract(
            "temporary weighted level cannot be published as a final file",
        )),
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_V2_FINAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_V2_FINAL_CORRUPT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;

    use cognivium_common::Digest;
    use cognivium_index_api::{
        ArtifactFile, ArtifactFileEmitter, ArtifactRangeFile, ArtifactWorkspacePlan,
        ScratchArtifact, ScratchId,
    };

    use super::*;
    use crate::format_v2::envelope::FileSpec;
    use crate::format_v2::file::{DecodedPage, DecodedPageSource, DecodedPageSourceFactory};
    use crate::format_v2::page::PageKind;
    use crate::format_v2::vertices::{VertexRoot, encode_root};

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
        finals: BTreeMap<String, Vec<u8>>,
        corrupt_reopen: bool,
    }

    impl ArtifactBuildWorkspace for MemoryWorkspace {
        fn write_scratch(
            &mut self,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ScratchArtifact> {
            Err(contract("scratch is outside final readback test"))
        }

        fn open_scratch(&self, _id: ScratchId) -> Result<ScratchArtifact> {
            Err(contract("scratch is outside final readback test"))
        }

        fn remove_scratch(&mut self, _id: ScratchId) -> Result<()> {
            Err(contract("scratch is outside final readback test"))
        }

        fn write_final(
            &mut self,
            name: &str,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes)?;
            let file = ArtifactFile {
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
            };
            self.finals.insert(name.to_owned(), bytes);
            Ok(file)
        }

        fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
            let mut bytes = self
                .finals
                .get(name)
                .cloned()
                .ok_or_else(|| contract("missing test final"))?;
            let pristine = bytes.clone();
            if self.corrupt_reopen {
                bytes[150] ^= 1;
            }
            Ok(ArtifactRangeFile::new(
                ArtifactFile {
                    bytes: pristine.len() as u64,
                    digest: Digest::blake3(&pristine),
                },
                Arc::new(Bytes(bytes)),
            ))
        }
    }

    #[derive(Debug, Clone)]
    struct RootFactory(Vec<u8>);

    #[derive(Debug)]
    struct RootSource(Option<Vec<u8>>);

    impl DecodedPageSourceFactory for RootFactory {
        fn open(&self) -> Result<Box<dyn DecodedPageSource>> {
            Ok(Box::new(RootSource(Some(self.0.clone()))))
        }
    }

    impl DecodedPageSource for RootSource {
        fn next_page(&mut self) -> Result<Option<DecodedPage>> {
            Ok(self.0.take().map(|payload| DecodedPage {
                kind: PageKind::Root,
                record_count: 0,
                first_fence: [0; 32],
                last_fence: [0; 32],
                payload,
            }))
        }
    }

    fn emitter(config: &PagedAnalyticsConfig) -> V2FileEmitter {
        let root = encode_root(
            &VertexRoot {
                vertices: 0,
                routes: Vec::new(),
            },
            config.layout.maximum_root_bytes,
        )
        .unwrap();
        V2FileEmitter::new(
            FileSpec {
                kind: FileKind::Vertices,
                page_payload_bytes: config.analytics.page_bytes,
                default_codec: config.analytics.codec.key(),
                snapshot: 0,
                config_digest: [7; 32],
            },
            Box::new(RootFactory(root)),
            PageCodecRuntime::isolated_with_builtins(),
        )
        .unwrap()
    }

    fn plan() -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 1,
            maximum_workspace_bytes: 4 * 1024 * 1024,
            maximum_scratch_entries: 1,
            maximum_final_bytes: 4 * 1024 * 1024,
            final_file_count: 6,
        }
    }

    #[test]
    fn final_file_is_reopened_fully_verified_and_semantically_decoded() {
        let config = PagedAnalyticsConfig::default();
        let mut inner = MemoryWorkspace::default();
        let mut workspace = TrackedArtifactBuildWorkspace::new(&mut inner, plan()).unwrap();
        let output = write_verified_v2_file(
            "vertices.bin",
            &mut emitter(&config),
            &mut workspace,
            &config,
            PageCodecRuntime::isolated_with_builtins(),
        )
        .unwrap();
        assert_eq!(output.semantic, FinalSemantic::Vertices { vertices: 0 });
        assert_eq!(output.control.records, 0);
        assert_eq!(output.full_readback.checked_pages, 1);
        assert_eq!(output.root_readback.checked_pages, 1);
        assert_eq!(output.source.len(), output.control.bytes);
    }

    #[test]
    fn reopen_damage_fails_before_control_is_returned() {
        let config = PagedAnalyticsConfig::default();
        let mut inner = MemoryWorkspace {
            corrupt_reopen: true,
            ..MemoryWorkspace::default()
        };
        let mut workspace = TrackedArtifactBuildWorkspace::new(&mut inner, plan()).unwrap();
        assert!(
            write_verified_v2_file(
                "vertices.bin",
                &mut emitter(&config),
                &mut workspace,
                &config,
                PageCodecRuntime::isolated_with_builtins(),
            )
            .is_err()
        );
    }
}
