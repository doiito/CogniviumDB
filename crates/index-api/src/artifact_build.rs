use std::fmt::Debug;
use std::io::{Read, Seek, Write};

use cognivium_common::Result;

use crate::ArtifactFile;

/// A single, bounded, sequential artifact file serialization pass.
pub trait ArtifactFileEmitter: Debug {
    fn maximum_bytes(&self) -> u64;
    fn emit(&mut self, output: &mut dyn Write) -> Result<()>;
}

/// Store-owned private staging file with bounded random access. Providers
/// never receive a filesystem path and cannot escape the workspace namespace.
pub trait ArtifactReadWriteSeek: Read + Write + Seek + Debug {}

impl<T: Read + Write + Seek + Debug> ArtifactReadWriteSeek for T {}

/// A single consume-once serialization pass that requires header/back-link
/// rewrites and final readback before the scratch artifact becomes visible to
/// the remainder of the build.
pub trait ArtifactSeekableFileEmitter: Debug {
    fn maximum_bytes(&self) -> u64;
    fn emit(&mut self, output: &mut dyn ArtifactReadWriteSeek) -> Result<()>;
}

/// Store-owned publication target. Providers never receive final paths.
pub trait ArtifactBuildSink {
    fn write_file(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile>;
}

/// A consume-once producer for one immutable artifact generation.
pub trait ArtifactSetProducer: Debug + Send {
    fn file_count(&self) -> usize;
    fn maximum_total_bytes(&self) -> u64;

    /// Memory owned only by the producer, excluding data shared with the
    /// returned index handle and scratch already included in build peak.
    fn additional_owned_memory_bytes(&self) -> u64 {
        0
    }

    fn produce(self: Box<Self>, sink: &mut dyn ArtifactBuildSink) -> Result<()>;
}
