use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

use cognivium_common::stream_io::DigestingWriter;
use cognivium_common::{Digest, Result};
use cognivium_index_api::{
    ArtifactBuildSink, ArtifactFile, ArtifactFileEmitter, ArtifactManifest, ArtifactManifestBody,
    ArtifactManifestSeed, ArtifactSetProducer,
};
use cognivium_resource_governor::IoContext;
use cognivium_resource_governor::stream_io::GovernedWriter;

use crate::emitter_io::BoundedWriter;
use crate::*;

#[derive(Debug)]
struct LocalBuildSink<'a> {
    store: &'a LocalArtifactStore,
    directory: &'a Path,
    context: IoContext,
    maximum_file_bytes: u64,
    maximum_total_bytes: u64,
    maximum_file_count: usize,
    declared_total_bytes: u64,
    total_bytes: u64,
    files: BTreeMap<String, ArtifactFile>,
}

impl ArtifactBuildSink for LocalBuildSink<'_> {
    fn write_file(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        validate_filename(name)?;
        if self.files.contains_key(name) || self.files.len() >= self.maximum_file_count {
            return Err(error(
                "INVALID_ARTIFACT",
                "streaming artifact file count or identity is invalid",
            ));
        }
        let maximum = emitter.maximum_bytes();
        self.declared_total_bytes = self
            .declared_total_bytes
            .checked_add(maximum)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "artifact byte count overflow"))?;
        if maximum > self.maximum_file_bytes || self.declared_total_bytes > self.maximum_total_bytes
        {
            return Err(error(
                "ARTIFACT_LIMIT",
                "streaming artifact declared bytes exceed publication limits",
            ));
        }
        let path = self.directory.join(name);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(io_error)?;
        let governed = GovernedWriter::new(file, self.store.device_io.clone(), self.context);
        let digesting = DigestingWriter::new(governed);
        let mut bounded = BoundedWriter::new(digesting, maximum);
        emitter.emit(&mut bounded)?;
        bounded.flush().map_err(io_error)?;
        let digesting = bounded.finish();
        let (governed, digest, bytes) = digesting.finish();
        let file: File = governed.into_inner();
        #[cfg(test)]
        self.store.maybe_fail(PublishFailurePoint::FileSync)?;
        crate::io::metadata(&self.store.device_io, self.context, || file.sync_all())?;
        self.total_bytes = self
            .total_bytes
            .checked_add(bytes)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "artifact byte count overflow"))?;
        if self.total_bytes > self.maximum_total_bytes {
            return Err(error(
                "ARTIFACT_LIMIT",
                "streaming artifact exceeds generation byte limit",
            ));
        }
        let metadata = ArtifactFile {
            bytes,
            digest: Digest::from_blake3_bytes(digest),
        };
        self.files.insert(name.to_owned(), metadata.clone());
        Ok(metadata)
    }
}

impl LocalArtifactStore {
    pub(crate) fn publish_streaming_generation(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn ArtifactSetProducer>,
    ) -> Result<ArtifactManifest> {
        let context = self.io_context();
        validate_key(&seed.key)?;
        validate_digest(&seed.descriptor_digest)?;
        validate_digest(&seed.config_digest)?;
        let file_count = producer.file_count();
        let producer_maximum = producer.maximum_total_bytes();
        if file_count == 0
            || file_count > MAX_ARTIFACT_FILES
            || producer_maximum == 0
            || producer_maximum > self.max_generation_bytes
        {
            return Err(error(
                "ARTIFACT_LIMIT",
                "streaming artifact producer limits are invalid",
            ));
        }
        let final_path = self.generation_path(&seed.key)?;
        if final_path.exists() {
            return Err(error(
                "ARTIFACT_EXISTS",
                "published artifact generation is immutable",
            ));
        }
        let parent = final_path
            .parent()
            .ok_or_else(|| error("INVALID_ARTIFACT_PATH", "artifact parent is missing"))?;
        let _capacity = capacity::reserve_streaming(
            producer_maximum,
            file_count,
            &self.root,
            &self.device_io,
            context,
            self.capacity_emergency_reserve_bytes,
            &self.capacity_counters,
        )?;
        let temporary = parent.join(format!(".tmp-{}", Uuid::now_v7()));
        crate::io::metadata(&self.device_io, context, || fs::create_dir(&temporary))?;
        let result = (|| {
            let mut sink = LocalBuildSink {
                store: self,
                directory: &temporary,
                context,
                maximum_file_bytes: self.max_file_bytes,
                maximum_total_bytes: producer_maximum,
                maximum_file_count: file_count,
                declared_total_bytes: 0,
                total_bytes: 0,
                files: BTreeMap::new(),
            };
            producer.produce(&mut sink)?;
            if sink.files.len() != file_count
                || sink.files.keys().collect::<BTreeSet<_>>().len() != file_count
            {
                return Err(error(
                    "INVALID_ARTIFACT",
                    "streaming producer emitted a different file set than declared",
                ));
            }
            let body = ArtifactManifestBody {
                seed,
                files: sink.files,
                total_bytes: sink.total_bytes,
            };
            let body_bytes = serde_json::to_vec(&body).map_err(json_error)?;
            let manifest = ArtifactManifest {
                manifest_digest: Digest::blake3(&body_bytes),
                body,
            };
            let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(json_error)?;
            if manifest_bytes.len() > MAX_MANIFEST_BYTES {
                return Err(error(
                    "ARTIFACT_LIMIT",
                    "artifact manifest exceeds byte limit",
                ));
            }
            crate::io::write_new_synced(
                &temporary.join(MANIFEST_FILE),
                &manifest_bytes,
                &self.device_io,
                context,
            )?;
            #[cfg(test)]
            self.maybe_fail(PublishFailurePoint::TemporaryDirectorySync)?;
            crate::io::sync_directory(&temporary, &self.device_io, context)?;
            #[cfg(test)]
            self.maybe_fail(PublishFailurePoint::Rename)?;
            crate::io::metadata(&self.device_io, context, || {
                fs::rename(&temporary, &final_path)
            })?;
            #[cfg(test)]
            self.maybe_fail(PublishFailurePoint::ParentDirectorySync)
                .inspect_err(|_| self.quarantine_uncertain_publish(&final_path, context))?;
            if let Err(value) = crate::io::sync_directory(parent, &self.device_io, context) {
                self.quarantine_uncertain_publish(&final_path, context);
                return Err(value);
            }
            Ok(manifest)
        })();
        if result.is_err() && temporary.exists() {
            let _ =
                crate::io::metadata(&self.device_io, context, || fs::remove_dir_all(&temporary));
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::StableError;
    use cognivium_index_api::{ArtifactKey, ArtifactStore, FormatVersion, IndexWatermark};
    use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Debug)]
    struct BytesEmitter {
        bytes: Vec<u8>,
        maximum: u64,
    }

    impl ArtifactFileEmitter for BytesEmitter {
        fn maximum_bytes(&self) -> u64 {
            self.maximum
        }

        fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
            for chunk in self.bytes.chunks(7) {
                output
                    .write_all(chunk)
                    .map_err(|value| StableError::new("TEST_STREAM_IO", value.to_string()))?;
            }
            Ok(())
        }
    }

    #[derive(Debug)]
    struct FilesProducer {
        files: Vec<(String, BytesEmitter)>,
        declared_count: usize,
        maximum_total: u64,
    }

    impl ArtifactSetProducer for FilesProducer {
        fn file_count(&self) -> usize {
            self.declared_count
        }

        fn maximum_total_bytes(&self) -> u64 {
            self.maximum_total
        }

        fn produce(mut self: Box<Self>, sink: &mut dyn ArtifactBuildSink) -> Result<()> {
            for (name, emitter) in &mut self.files {
                sink.write_file(name, emitter)?;
            }
            Ok(())
        }
    }

    fn seed(generation: u64) -> ArtifactManifestSeed {
        ArtifactManifestSeed {
            format: FormatVersion { major: 1, minor: 0 },
            key: ArtifactKey {
                index_id: IndexId::parse("streaming-index").unwrap(),
                generation: Generation(generation),
            },
            provider: ProviderId::parse("test.streaming").unwrap(),
            descriptor_digest: Digest::blake3(b"descriptor"),
            config_digest: Digest::blake3(b"config"),
            watermark: IndexWatermark {
                base_seq: CommitSeq(7),
                delta_seq: CommitSeq(7),
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
        }
    }

    fn producer(maximum: u64) -> Box<dyn ArtifactSetProducer> {
        Box::new(FilesProducer {
            files: vec![
                (
                    "data.bin".into(),
                    BytesEmitter {
                        bytes: (0..129).map(|value| value as u8).collect(),
                        maximum,
                    },
                ),
                (
                    "meta.json".into(),
                    BytesEmitter {
                        bytes: b"{\"format\":1}".to_vec(),
                        maximum: 64,
                    },
                ),
            ],
            declared_count: 2,
            maximum_total: maximum + 64,
        })
    }

    #[derive(Debug)]
    struct CountingProducer {
        calls: Arc<AtomicU64>,
    }

    impl ArtifactSetProducer for CountingProducer {
        fn file_count(&self) -> usize {
            1
        }

        fn maximum_total_bytes(&self) -> u64 {
            64
        }

        fn produce(self: Box<Self>, sink: &mut dyn ArtifactBuildSink) -> Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let mut emitter = BytesEmitter {
                bytes: b"capacity".to_vec(),
                maximum: 64,
            };
            sink.write_file("data.bin", &mut emitter)?;
            Ok(())
        }
    }

    #[test]
    fn streaming_publish_is_digest_bound_immutable_and_byte_exact() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let manifest = store.publish_streaming(seed(1), producer(256)).unwrap();
        assert_eq!(manifest.body.total_bytes, 141);
        assert_eq!(manifest.body.files["data.bin"].bytes, 129);
        let opened = store
            .open(&manifest.body.seed.key, &manifest.manifest_digest)
            .unwrap();
        assert_eq!(
            opened.files["data.bin"],
            (0..129).map(|v| v as u8).collect::<Vec<_>>()
        );
        assert_eq!(
            store
                .publish_streaming(seed(1), producer(256))
                .unwrap_err()
                .code,
            "ARTIFACT_EXISTS"
        );
    }

    #[test]
    fn streaming_capacity_rejects_before_producer_and_retry_succeeds() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let store = LocalArtifactStore::open_with_governor(root.path(), governor.clone())
            .unwrap()
            .with_capacity_emergency_reserve_bytes(1);
        let calls = Arc::new(AtomicU64::new(0));
        let held = governor
            .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
            .unwrap();
        let artifact_seed = seed(41);

        let error = store
            .publish_streaming(
                artifact_seed.clone(),
                Box::new(CountingProducer {
                    calls: Arc::clone(&calls),
                }),
            )
            .unwrap_err();
        assert_eq!(error.code, "DEVICE_CAPACITY");
        assert!(error.retryable);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(!store.contains(&artifact_seed.key).unwrap());
        assert_eq!(store.capacity_snapshot().rejections, 1);

        drop(held);
        store
            .publish_streaming(
                artifact_seed.clone(),
                Box::new(CountingProducer {
                    calls: Arc::clone(&calls),
                }),
            )
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(store.contains(&artifact_seed.key).unwrap());
        let capacity = store.capacity_snapshot();
        assert_eq!(capacity.streaming_admissions, 1);
        assert_eq!(capacity.rejections, 1);
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    }

    #[test]
    fn streaming_limits_duplicates_and_declared_shape_fail_without_visibility() {
        for (generation, producer) in [
            (2, producer(128)),
            (
                3,
                Box::new(FilesProducer {
                    files: vec![
                        (
                            "same.bin".into(),
                            BytesEmitter {
                                bytes: vec![1],
                                maximum: 1,
                            },
                        ),
                        (
                            "same.bin".into(),
                            BytesEmitter {
                                bytes: vec![2],
                                maximum: 1,
                            },
                        ),
                    ],
                    declared_count: 2,
                    maximum_total: 2,
                }) as Box<dyn ArtifactSetProducer>,
            ),
            (
                4,
                Box::new(FilesProducer {
                    files: Vec::new(),
                    declared_count: 1,
                    maximum_total: 1,
                }),
            ),
        ] {
            let root = tempfile::tempdir().unwrap();
            let store = LocalArtifactStore::open(root.path()).unwrap();
            let artifact_seed = seed(generation);
            assert!(
                store
                    .publish_streaming(artifact_seed.clone(), producer)
                    .is_err()
            );
            assert!(!store.contains(&artifact_seed.key).unwrap());
        }
    }

    #[test]
    fn streaming_publication_failures_never_expose_a_partial_generation() {
        for (offset, point) in [
            PublishFailurePoint::FileSync,
            PublishFailurePoint::TemporaryDirectorySync,
            PublishFailurePoint::Rename,
            PublishFailurePoint::ParentDirectorySync,
        ]
        .into_iter()
        .enumerate()
        {
            let root = tempfile::tempdir().unwrap();
            let store = LocalArtifactStore::open(root.path()).unwrap();
            store.inject_once(point);
            let artifact_seed = seed(10 + offset as u64);
            assert!(
                store
                    .publish_streaming(artifact_seed.clone(), producer(256))
                    .is_err()
            );
            assert!(!store.contains(&artifact_seed.key).unwrap());
        }
    }
}
