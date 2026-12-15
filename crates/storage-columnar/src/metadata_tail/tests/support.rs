use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::*;

#[derive(Debug, Default)]
pub(super) struct SpoolState {
    pub mode: AtomicUsize,
    pub appends: AtomicUsize,
    pub finishes: AtomicUsize,
    pub owner_drops: AtomicUsize,
    pub reader_drops: AtomicUsize,
    pub max_read: AtomicUsize,
}

#[derive(Debug)]
pub(super) struct FixtureSpool {
    pub bytes: Option<Vec<u8>>,
    pub state: Arc<SpoolState>,
}

impl FixtureSpool {
    pub fn empty(state: &Arc<SpoolState>) -> Box<Self> {
        Box::new(Self {
            bytes: Some(Vec::new()),
            state: state.clone(),
        })
    }
}

impl MetadataSpool for FixtureSpool {
    fn len(&self) -> u64 {
        self.bytes.as_ref().unwrap().len() as u64
    }
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.state.appends.fetch_add(1, Ordering::Relaxed);
        if self.state.mode.load(Ordering::Relaxed) == 1 {
            return Err(io::Error::other("injected metadata append failure"));
        }
        self.bytes.as_mut().unwrap().extend_from_slice(bytes);
        Ok(())
    }
    fn finish_writing(mut self: Box<Self>) -> io::Result<Box<dyn MetadataSpoolReader>> {
        self.state.finishes.fetch_add(1, Ordering::Relaxed);
        let mode = self.state.mode.load(Ordering::Relaxed);
        if mode == 2 {
            return Err(io::Error::other("injected metadata finish failure"));
        }
        let mut bytes = self.bytes.take().unwrap();
        if mode == 3 {
            bytes.pop();
        }
        if mode == 4 {
            bytes.push(0x5a);
        }
        let mut input = Cursor::new(bytes);
        if mode == 7 {
            input.set_position(1);
        }
        Ok(Box::new(FixtureReader {
            input,
            state: self.state.clone(),
        }))
    }
}
impl Drop for FixtureSpool {
    fn drop(&mut self) {
        self.state.owner_drops.fetch_add(1, Ordering::Relaxed);
    }
}

struct FixtureReader {
    input: Cursor<Vec<u8>>,
    state: Arc<SpoolState>,
}
impl Read for FixtureReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        self.state
            .max_read
            .fetch_max(output.len(), Ordering::Relaxed);
        if self.state.mode.load(Ordering::Relaxed) == 6 {
            return Err(io::Error::other("injected metadata read failure"));
        }
        // Force fragment handling even when the caller provides a large buffer.
        let count = output.len().min(4093);
        self.input.read(&mut output[..count])
    }
}
impl Seek for FixtureReader {
    fn seek(&mut self, at: SeekFrom) -> io::Result<u64> {
        self.input.seek(at)
    }
}
impl Drop for FixtureReader {
    fn drop(&mut self) {
        self.state.reader_drops.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug)]
pub(super) struct SinkState {
    pub fail_write: AtomicBool,
    pub fail_read: AtomicBool,
    pub bytes: AtomicUsize,
    pub drops: AtomicUsize,
}
impl SinkState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            fail_write: AtomicBool::new(false),
            fail_read: AtomicBool::new(false),
            bytes: AtomicUsize::new(0),
            drops: AtomicUsize::new(0),
        })
    }
}
#[derive(Debug)]
pub(super) struct FixtureSink {
    pub output: Cursor<Vec<u8>>,
    pub state: Arc<SinkState>,
}
impl FixtureSink {
    pub fn new(state: &Arc<SinkState>) -> Self {
        Self {
            output: Cursor::new(Vec::new()),
            state: state.clone(),
        }
    }
}
impl Read for FixtureSink {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if self.state.fail_read.load(Ordering::Relaxed) {
            return Err(io::Error::other("injected Data read failure"));
        }
        self.output.read(bytes)
    }
}
impl Write for FixtureSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.state.fail_write.load(Ordering::Relaxed) {
            return Err(io::Error::other("injected Data write failure"));
        }
        let result = self.output.write(bytes);
        self.state
            .bytes
            .store(self.output.get_ref().len(), Ordering::Relaxed);
        result
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Seek for FixtureSink {
    fn seek(&mut self, at: SeekFrom) -> io::Result<u64> {
        self.output.seek(at)
    }
}
impl Drop for FixtureSink {
    fn drop(&mut self) {
        self.state.drops.fetch_add(1, Ordering::Relaxed);
    }
}

pub(super) fn limits() -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 3,
        max_rows: 4096,
        max_row_groups: 4096,
        max_cached_row_groups: 16,
        max_cached_row_group_bytes: 1,
        max_row_group_bytes: 2 * 1024 * 1024,
        max_decoded_row_group_bytes: 2 * 1024 * 1024,
        max_column_bytes: 2 * 1024 * 1024,
        max_payload_bytes: 65536,
        max_total_payload_bytes: 16 * 1024 * 1024,
        max_segment_bytes: 32 * 1024 * 1024,
        payload_page_bytes: 1024,
        ..ColumnarLimits::default()
    }
}

pub(super) fn rows(count: usize, payload_bytes: usize) -> Vec<PhysicalRow> {
    (0..count)
        .map(|i| PhysicalRow {
            resource_id: cognivium_types::ResourceId::parse(format!("tail-{i:06}")).unwrap(),
            commit_seq: cognivium_types::CommitSeq(i as u64 + 1),
            type_url: "tail.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![b'a' + (i % 23) as u8; payload_bytes],
        })
        .collect()
}

#[derive(Debug)]
struct LengthProjector;
impl TypedColumnProjector for LengthProjector {
    fn key(&self) -> TypedProjectorKey {
        TypedProjectorKey::new(19, 1)
    }
    fn project(
        &self,
        source: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> cognivium_common::Result<()> {
        output.push(Some(TypedColumnValue::UnsignedInteger(
            source.payload.len() as u64,
        )));
        Ok(())
    }
}
pub(super) fn codecs(typed: bool) -> Arc<ColumnCodecRegistry> {
    let mut codecs = ColumnCodecRegistry::with_builtins();
    if typed {
        codecs
            .typed_projections_mut()
            .register_projector(Arc::new(LengthProjector))
            .unwrap();
        codecs
            .typed_projections_mut()
            .register_schema(
                TypedProjectionSchema::new(
                    17,
                    1,
                    1,
                    TypedProjectorKey::new(19, 1),
                    "tail.test",
                    1,
                    1,
                    vec![TypedField {
                        field_id: 1,
                        name: "length".into(),
                        kind: TypedValueKind::UnsignedInteger,
                        nullable: false,
                        max_value_bytes: 8,
                    }],
                )
                .unwrap(),
            )
            .unwrap();
    }
    Arc::new(codecs)
}
