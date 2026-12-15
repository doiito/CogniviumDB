use super::*;
use std::fmt;
use std::fs::{File, create_dir_all, read, write};
use std::io;
use std::os::unix::fs::FileExt;

#[derive(Debug, Clone, Copy)]
pub(super) struct Case {
    pub major: u16,
    pub minor: u16,
    pub groups: usize,
    pub mode: usize,
}
impl Case {
    pub fn id(self) -> String {
        format!(
            "v{}m{}-k{}-g{}",
            self.major, self.minor, self.mode, self.groups
        )
    }
}
pub(super) fn cases() -> Vec<Case> {
    let mut result = vec![
        Case {
            major: 3,
            minor: 1,
            groups: 0,
            mode: 0,
        },
        Case {
            major: 3,
            minor: 1,
            groups: 4,
            mode: 0,
        },
    ];
    for groups in [1, 128, 8192] {
        for mode in 0..3 {
            result.push(Case {
                major: 3,
                minor: 1,
                groups,
                mode,
            });
        }
    }
    for (major, minor) in [(3, 0), (2, 0)] {
        for groups in [0, 1, 128] {
            result.push(Case {
                major,
                minor,
                groups,
                mode: 0,
            });
        }
    }
    assert_eq!(result.len(), 17);
    result
}

fn limits() -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 1,
        max_cached_row_groups: 64,
        max_cached_row_group_bytes: 1024 * 1024,
        ..ColumnarLimits::default()
    }
}
fn values(case: Case) -> Vec<PhysicalRow> {
    let mut rows = (0..case.groups)
        .map(|index| {
            let id = match case.mode {
                0 => format!("key/{:08}", index * 2),
                1 => format!("tenant/知识/{}/{:08}", "长公共前缀".repeat(18), index * 2),
                _ => {
                    let mut state = (index as u64 + 1).wrapping_mul(0x9e3779b97f4a7c15);
                    let mut id = String::new();
                    for _ in 0..48 {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        id.push((b'a' + (state % 26) as u8) as char);
                    }
                    id
                }
            };
            let mut payload = vec![42; 16];
            payload[..8].copy_from_slice(&(index as u64).to_le_bytes());
            PhysicalRow {
                resource_id: ResourceId::parse(id).unwrap(),
                commit_seq: CommitSeq(index as u64 + 1),
                type_url: "type.combined".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload,
            }
        })
        .collect::<Vec<_>>();
    rows.sort_by(|a, b| (&a.resource_id, a.commit_seq).cmp(&(&b.resource_id, b.commit_seq)));
    assert!(
        rows.windows(2)
            .all(|p| p[0].resource_id != p[1].resource_id)
    );
    rows
}

pub(super) fn prepare(root: &Path) {
    assert!(!root.join("manifest.json").exists());
    create_dir_all(root).unwrap();
    let mut manifest = serde_json::Map::new();
    for case in cases() {
        let rows = values(case);
        let limits = limits();
        let bytes = if case.major == 2 {
            crate::codec::encode_v2_fixture(rows, &limits).unwrap()
        } else {
            let bytes = crate::codec::encode_sorted(rows, &limits).unwrap();
            if case.minor == 0 {
                crate::format_v3::downgrade_to_minor0_fixture(bytes).unwrap()
            } else {
                bytes
            }
        };
        let path = root.join(format!("{}.bin", case.id()));
        assert!(!path.exists());
        write(path, &bytes).unwrap();
        manifest.insert(case.id(),json!({"digest":Digest::blake3(&bytes),"crc32":cognivium_common::checksum::hash(&bytes),"bytes":bytes.len(),"rows":case.groups}));
    }
    write(
        root.join("manifest.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    println!("COMBINED_PREPARED {}", json!({"files":manifest.len()}));
}

enum Backend {
    Memory(Arc<[u8]>),
    File(File),
}
pub(super) struct ProbeSource {
    backend: Backend,
    length: u64,
    calls: AtomicU64,
    bytes: AtomicU64,
    resident: AtomicU64,
    resident_bytes: AtomicU64,
}
impl fmt::Debug for ProbeSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CombinedSource")
            .field("backend", &self.backend_name())
            .field("bytes", &self.length)
            .finish()
    }
}
impl ProbeSource {
    pub fn snapshot(&self) -> [u64; 4] {
        [
            self.calls.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
            self.resident.load(Ordering::Relaxed),
            self.resident_bytes.load(Ordering::Relaxed),
        ]
    }
}
impl ByteSource for ProbeSource {
    fn len(&self) -> u64 {
        self.length
    }
    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        match &self.backend {
            Backend::Memory(bytes) => {
                let start = usize::try_from(offset)
                    .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
                let end = start
                    .checked_add(buffer.len())
                    .ok_or(io::ErrorKind::InvalidInput)?;
                buffer.copy_from_slice(bytes.get(start..end).ok_or(io::ErrorKind::UnexpectedEof)?);
            }
            Backend::File(file) => file.read_exact_at(buffer, offset)?,
        }
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(buffer.len() as u64, Ordering::Relaxed);
        Ok(())
    }
    fn resident_slice(&self, offset: u64, length: usize) -> Option<&[u8]> {
        let Backend::Memory(bytes) = &self.backend else {
            return None;
        };
        let start = usize::try_from(offset).ok()?;
        let slice = bytes.get(start..start.checked_add(length)?)?;
        self.resident.fetch_add(1, Ordering::Relaxed);
        self.resident_bytes
            .fetch_add(length as u64, Ordering::Relaxed);
        Some(slice)
    }
    fn backend_name(&self) -> &'static str {
        match self.backend {
            Backend::Memory(_) => "combined-memory",
            Backend::File(_) => "combined-file",
        }
    }
    fn usage(&self) -> crate::ByteSourceUsage {
        let s = self.snapshot();
        crate::ByteSourceUsage {
            read_calls: s[0],
            read_bytes: s[1],
            backend_calls: s[0],
            ..crate::ByteSourceUsage::default()
        }
    }
}

pub(super) struct Fixture {
    pub source: Arc<ProbeSource>,
    pub limits: ColumnarLimits,
    pub expected: ExpectedSegmentIntegrity,
    pub values: Vec<PhysicalRow>,
    codecs: Arc<ColumnCodecRegistry>,
}
impl Fixture {
    pub fn load(root: &Path, case: Case, file: bool) -> Self {
        let manifest: Value =
            serde_json::from_slice(&read(root.join("manifest.json")).unwrap()).unwrap();
        let path = root.join(format!("{}.bin", case.id()));
        let bytes = read(&path).unwrap();
        let digest = Digest::blake3(&bytes);
        let crc32 = cognivium_common::checksum::hash(&bytes);
        assert_eq!(
            serde_json::to_value(&digest).unwrap(),
            manifest[case.id()]["digest"]
        );
        assert_eq!(
            bytes.len() as u64,
            manifest[case.id()]["bytes"].as_u64().unwrap()
        );
        assert_eq!(crc32 as u64, manifest[case.id()]["crc32"].as_u64().unwrap());
        assert_eq!(
            case.groups as u64,
            manifest[case.id()]["rows"].as_u64().unwrap()
        );
        let length = bytes.len() as u64;
        let backend = if file {
            Backend::File(File::open(path).unwrap())
        } else {
            Backend::Memory(Arc::from(bytes))
        };
        Self {
            source: Arc::new(ProbeSource {
                backend,
                length,
                calls: AtomicU64::new(0),
                bytes: AtomicU64::new(0),
                resident: AtomicU64::new(0),
                resident_bytes: AtomicU64::new(0),
            }),
            limits: limits(),
            expected: ExpectedSegmentIntegrity {
                digest,
                crc32,
                row_count: case.groups,
            },
            values: values(case),
            codecs: Arc::new(ColumnCodecRegistry::with_builtins()),
        }
    }
    pub fn open(&self, cache: RowGroupCachePool) -> SegmentReader {
        SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            self.source.clone(),
            0..self.source.len(),
            self.limits.clone(),
            cache,
            self.codecs.clone(),
            self.expected.clone(),
        )
        .unwrap()
    }
}
