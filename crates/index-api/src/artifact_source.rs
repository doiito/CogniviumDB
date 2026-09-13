use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{ArtifactFile, ArtifactManifest};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactSourceUsage {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub read_errors: u64,
    #[serde(default)]
    pub backend_calls: u64,
    #[serde(default)]
    pub backend_interrupts: u64,
    #[serde(default)]
    pub backend_short_progress: u64,
}

pub trait ArtifactByteSource: Debug + Send + Sync {
    fn len(&self) -> u64;

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()>;

    fn backend_name(&self) -> &'static str {
        "custom"
    }

    fn usage(&self) -> ArtifactSourceUsage {
        ArtifactSourceUsage::default()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Debug, Clone)]
pub struct ArtifactRangeFile {
    pub metadata: ArtifactFile,
    pub source: Arc<dyn ArtifactByteSource>,
}

impl ArtifactRangeFile {
    pub fn new(metadata: ArtifactFile, source: Arc<dyn ArtifactByteSource>) -> Self {
        Self { metadata, source }
    }
}

#[derive(Debug, Clone)]
pub struct ArtifactRangeSnapshot {
    pub manifest: ArtifactManifest,
    pub files: BTreeMap<String, ArtifactRangeFile>,
    _memory_owner: Option<Arc<dyn Debug + Send + Sync>>,
}

impl ArtifactRangeSnapshot {
    pub fn new(manifest: ArtifactManifest, files: BTreeMap<String, ArtifactRangeFile>) -> Self {
        Self {
            manifest,
            files,
            _memory_owner: None,
        }
    }

    pub fn with_memory_owner<T>(
        manifest: ArtifactManifest,
        files: BTreeMap<String, ArtifactRangeFile>,
        memory_owner: T,
    ) -> Self
    where
        T: Debug + Send + Sync + 'static,
    {
        Self {
            manifest,
            files,
            _memory_owner: Some(Arc::new(memory_owner)),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactOpenMode {
    #[default]
    Eager,
    VerifiedRange,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct EmptySource;

    impl ArtifactByteSource for EmptySource {
        fn len(&self) -> u64 {
            0
        }

        fn read_exact_at(&self, _: u64, output: &mut [u8]) -> io::Result<()> {
            if output.is_empty() {
                Ok(())
            } else {
                Err(io::Error::new(io::ErrorKind::UnexpectedEof, "empty"))
            }
        }
    }

    #[derive(Debug)]
    struct DropOwner(Arc<AtomicUsize>);

    impl Drop for DropOwner {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn source_usage_accepts_reports_from_before_backend_counters() {
        let usage: ArtifactSourceUsage =
            serde_json::from_str(r#"{"read_calls":3,"read_bytes":4096,"read_errors":1}"#).unwrap();
        assert_eq!(
            usage,
            ArtifactSourceUsage {
                read_calls: 3,
                read_bytes: 4_096,
                read_errors: 1,
                backend_calls: 0,
                backend_interrupts: 0,
                backend_short_progress: 0,
            }
        );
    }

    #[test]
    fn source_defaults_and_snapshot_clone_share_one_owner() {
        let source: Arc<dyn ArtifactByteSource> = Arc::new(EmptySource);
        assert!(source.is_empty());
        assert_eq!(source.backend_name(), "custom");
        assert_eq!(source.usage(), ArtifactSourceUsage::default());

        let drops = Arc::new(AtomicUsize::new(0));
        let manifest: ArtifactManifest = serde_json::from_str(
            r#"{"body":{"seed":{"format":{"major":1,"minor":0},"key":{"index_id":"i","generation":1},"provider":"p","descriptor_digest":{"algorithm":"blake3","value":"0000000000000000000000000000000000000000000000000000000000000000"},"config_digest":{"algorithm":"blake3","value":"0000000000000000000000000000000000000000000000000000000000000000"},"watermark":{"base_seq":0,"delta_seq":0,"schema_generation":1,"policy_generation":1}},"files":{},"total_bytes":0},"manifest_digest":{"algorithm":"blake3","value":"0000000000000000000000000000000000000000000000000000000000000000"}}"#,
        )
        .unwrap();
        let snapshot = ArtifactRangeSnapshot::with_memory_owner(
            manifest,
            BTreeMap::new(),
            DropOwner(drops.clone()),
        );
        let cloned = snapshot.clone();
        drop(snapshot);
        assert_eq!(drops.load(Ordering::Relaxed), 0);
        drop(cloned);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    }
}
