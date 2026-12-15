use std::fs::File;
use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::SharedMemoryBudget;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectIdentity, ObjectKind,
    SEALED_FRAME_OVERHEAD_BYTES,
};
use cognivium_envelope_immutable::{
    CHUNK_BYTES, EncryptedAppendSpool, EncryptedReader, EncryptedSink, EncryptedSpoolReader,
    ImmutableBinding, PhysicalReadAt,
};
use cognivium_storage_columnar::*;
use cognivium_types::{CommitSeq, ResourceId};
use zeroize::Zeroizing;

pub const KEY: &str = "metadata-tail-consumer-key";

pub fn identity() -> ObjectIdentity {
    ObjectIdentity {
        database_id: [11; 16],
        security_domain: [12; 16],
        object_id: [13; 16],
        generation: 42,
        kind: ObjectKind::Storage,
    }
}

#[derive(Debug, Default)]
pub struct Provider {
    pub decrypted: AtomicUsize,
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        assert_eq!(key, KEY);
        let scratch = ObjectIdentity {
            kind: ObjectKind::Scratch,
            ..identity()
        };
        assert!(*context == identity().kms_context() || *context == scratch.kms_context());
        GeneratedDataKey::new(
            KEY.into(),
            b"wrapped-tail-test-key".to_vec(),
            Zeroizing::new([37; 32]),
        )
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        assert_eq!(key, KEY);
        assert_eq!(wrapped, b"wrapped-tail-test-key");
        assert_eq!(context, &identity().kms_context());
        self.decrypted.fetch_add(1, Ordering::Relaxed);
        Ok(Zeroizing::new([37; 32]))
    }
}

#[derive(Debug)]
struct Spool(EncryptedAppendSpool<File>);
impl MetadataSpool for Spool {
    fn len(&self) -> u64 {
        self.0.len()
    }
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.append(bytes)
    }
    fn finish_writing(self: Box<Self>) -> io::Result<Box<dyn MetadataSpoolReader>> {
        Ok(Box::new(SpoolReader(self.0.finish_writing()?)))
    }
}
#[derive(Debug)]
struct SpoolReader(EncryptedSpoolReader<File>);
impl Read for SpoolReader {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.0.read(b)
    }
}
impl Seek for SpoolReader {
    fn seek(&mut self, at: SeekFrom) -> io::Result<u64> {
        self.0.seek(at)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    pub at: u64,
    pub bytes: usize,
}

#[derive(Debug)]
pub struct CountingFile {
    pub file: File,
    pub reads: Mutex<Vec<Frame>>,
}
impl PhysicalReadAt for CountingFile {
    fn physical_len(&self) -> io::Result<u64> {
        self.file.physical_len()
    }
    fn read_exact_at(&self, at: u64, b: &mut [u8]) -> io::Result<()> {
        self.reads
            .lock()
            .unwrap()
            .push(Frame { at, bytes: b.len() });
        PhysicalReadAt::read_exact_at(&self.file, at, b)
    }
}

#[derive(Debug)]
pub struct Source {
    pub reader: EncryptedReader<Arc<CountingFile>>,
    pub logical_reads: Mutex<Vec<(u64, usize)>>,
}
impl ByteSource for Source {
    fn len(&self) -> u64 {
        self.reader.len()
    }
    fn read_exact_at(&self, at: u64, b: &mut [u8]) -> io::Result<()> {
        self.logical_reads.lock().unwrap().push((at, b.len()));
        self.reader.read_exact_at(at, b)
    }
}

#[derive(Debug)]
pub struct Fixture {
    pub physical: Arc<CountingFile>,
    pub provider: Provider,
    pub binding: ImmutableBinding,
    pub proof: ExpectedMetadataTailIntegrity,
    pub limits: ColumnarLimits,
    pub values: Vec<PhysicalRow>,
    pub prefix: usize,
    pub frames: Vec<Frame>,
    pub terminal: Frame,
    pub header_bytes: usize,
}

impl Fixture {
    pub fn new(phase: u64) -> Self {
        let limits = ColumnarLimits {
            row_group_rows: 1,
            max_rows: 4096,
            max_row_groups: 4096,
            max_cached_row_groups: 16,
            max_cached_row_group_bytes: 1,
            max_row_group_bytes: 2 * 1024 * 1024,
            max_decoded_row_group_bytes: 2 * 1024 * 1024,
            max_column_bytes: 2 * 1024 * 1024,
            max_payload_bytes: 65536,
            max_total_payload_bytes: 16 * 1024 * 1024,
            payload_page_bytes: 1024,
            max_segment_bytes: 32 * 1024 * 1024,
            ..ColumnarLimits::default()
        };
        limits.validate().unwrap();
        let values: Vec<_> = (0..384)
            .map(|i| PhysicalRow {
                resource_id: ResourceId::parse(format!("frame-{i:06}")).unwrap(),
                commit_seq: CommitSeq(1),
                type_url: "tail.test".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![b'a' + (i % 23) as u8; 64],
            })
            .collect();
        let provider = Provider::default();
        let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
        let spool = EncryptedAppendSpool::new(
            tempfile::tempfile().unwrap(),
            &provider,
            KEY,
            ObjectIdentity {
                kind: ObjectKind::Scratch,
                ..identity()
            },
            limits.max_segment_bytes as u64,
            &memory,
        )
        .unwrap();
        let mut writer = MetadataTailEncoder::with_sink(
            Cursor::new(Vec::new()),
            Box::new(Spool(spool)),
            limits.clone(),
        )
        .unwrap();
        for value in &values {
            writer.push(value.clone()).unwrap();
        }
        let (bytes, stats) = writer.finish_into().unwrap();
        assert_eq!(memory.usage().used, 0);
        assert!(stats.metadata.metadata_bytes > CHUNK_BYTES as u64);
        let bytes = bytes.into_inner();
        let relative = u64::from_le_bytes(bytes[48..56].try_into().unwrap());
        let align = CHUNK_BYTES as u64;
        let prefix = ((align + phase - relative % align) % align) as usize;
        let plain = [vec![0xa5; prefix], bytes].concat();
        let mut sink = EncryptedSink::new(
            tempfile::tempfile().unwrap(),
            &provider,
            KEY,
            identity(),
            plain.len() as u64,
            &memory,
        )
        .unwrap();
        sink.write_all(&plain).unwrap();
        let (file, binding) = sink.finish().unwrap();
        assert_eq!(memory.usage().used, 0);
        let mut header = [0; 14];
        PhysicalReadAt::read_exact_at(&file, 0, &mut header).unwrap();
        let header_bytes = u32::from_le_bytes(header[10..14].try_into().unwrap()) as usize;
        let data = 14 + header_bytes as u64;
        let logical = binding.logical_bytes;
        let bodies = logical.saturating_sub(align).div_ceil(align);
        assert!(bodies > 1);
        let overhead = SEALED_FRAME_OVERHEAD_BYTES as u64;
        let last = logical - bodies * align;
        let prefix_at = data + (bodies - 1) * (align + overhead) + last + overhead;
        let mut frames = vec![Frame {
            at: prefix_at,
            bytes: CHUNK_BYTES + overhead as usize,
        }];
        for index in 0..bodies {
            let bytes = if index + 1 == bodies { last } else { align };
            frames.push(Frame {
                at: data + index * (align + overhead),
                bytes: (bytes + overhead) as usize,
            });
        }
        assert_eq!(frames.len(), binding.data_frames as usize);
        let terminal = Frame {
            at: prefix_at + align + overhead,
            bytes: (8 + 8 + 4 + 32) + overhead as usize,
        };
        assert_eq!(terminal.at + terminal.bytes as u64, binding.physical_bytes);
        Self {
            physical: Arc::new(CountingFile {
                file,
                reads: Mutex::new(Vec::new()),
            }),
            provider,
            binding,
            proof: ExpectedMetadataTailIntegrity {
                segment: ExpectedSegmentIntegrity {
                    digest: stats.segment.digest,
                    crc32: stats.segment.crc32,
                    row_count: stats.segment.rows,
                },
                metadata: stats.metadata,
            },
            limits,
            values,
            prefix,
            frames,
            terminal,
            header_bytes,
        }
    }

    pub fn source(&self, memory: &SharedMemoryBudget) -> Arc<Source> {
        Arc::new(Source {
            reader: EncryptedReader::open(
                self.physical.clone(),
                &self.provider,
                KEY,
                identity(),
                self.binding,
                self.binding.logical_bytes,
                memory,
            )
            .unwrap(),
            logical_reads: Mutex::new(Vec::new()),
        })
    }

    pub fn expected_open_reads(&self) -> Vec<Frame> {
        let mut reads = vec![
            Frame { at: 0, bytes: 14 },
            Frame {
                at: 14,
                bytes: self.header_bytes,
            },
        ];
        let mut at = 0;
        while at < self.binding.physical_bytes {
            let count = (self.binding.physical_bytes - at).min(CHUNK_BYTES as u64) as usize;
            reads.push(Frame { at, bytes: count });
            at += count as u64;
        }
        reads.push(self.terminal.clone());
        reads.extend(self.frames.clone());
        reads
    }

    pub fn frames_for(&self, at: u64, bytes: usize) -> Vec<Frame> {
        assert!(bytes > 0);
        let start = at / CHUNK_BYTES as u64;
        let end = (at + bytes as u64 - 1) / CHUNK_BYTES as u64;
        self.frames[start as usize..=end as usize].to_vec()
    }

    pub fn columnar(
        &self,
        source: Arc<Source>,
        cache: RowGroupCachePool,
        full: bool,
        aligned: bool,
    ) -> SegmentReader {
        SegmentReader::open_source_region_with_cache_and_codecs_metadata_tail_with_options(
            source,
            self.prefix as u64..self.binding.logical_bytes,
            self.limits.clone(),
            cache,
            Arc::new(ColumnCodecRegistry::with_builtins()),
            (!full).then(|| self.proof.clone()),
            if aligned {
                MetadataTailReadOptions::source_aligned_64k()
            } else {
                MetadataTailReadOptions::default()
            },
        )
        .unwrap()
    }
}
