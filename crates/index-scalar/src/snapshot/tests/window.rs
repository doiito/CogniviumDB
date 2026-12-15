use super::*;
use std::sync::Mutex;

#[derive(Debug)]
struct Counted {
    bytes: BytesSource,
    reads: Mutex<Vec<(u64, usize)>>,
    fail_at: Option<u64>,
}

impl Counted {
    fn new(bytes: Vec<u8>) -> Arc<Self> {
        Arc::new(Self {
            bytes: BytesSource(bytes),
            reads: Mutex::default(),
            fail_at: None,
        })
    }
}

impl ArtifactByteSource for Counted {
    fn len(&self) -> u64 {
        self.bytes.len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.reads.lock().unwrap().push((offset, output.len()));
        if self
            .fail_at
            .is_some_and(|at| (offset..offset + output.len() as u64).contains(&at))
        {
            return Err(io::Error::other("window source failure"));
        }
        self.bytes.read_exact_at(offset, output)
    }
}

fn record(i: usize) -> SnapshotRecord {
    SnapshotRecord {
        tenant: format!("tenant-{}", i % 2),
        id: format!("memory-{i:08}"),
        kind: "episodic".into(),
        agent_id: "代理-b".into(),
        event_time: (!i.is_multiple_of(3)).then_some(i as i64),
    }
}

fn encode(records: impl IntoIterator<Item = SnapshotRecord>) -> (Vec<u8>, Footer) {
    let mut bytes = vec![0; HEADER_BYTES];
    let mut count = 0;
    for row in records {
        let body = row.encode().unwrap();
        bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&body);
        bytes.extend_from_slice(&checksum::hash(&body).to_le_bytes());
        count += 1;
    }
    let footer = Footer {
        snapshot: CommitSeq(10),
        records: count,
        payload_bytes: (bytes.len() - HEADER_BYTES) as u64,
        file_bytes: (bytes.len() + FOOTER_BYTES) as u64,
        payload_digest: *blake3::hash(&bytes[HEADER_BYTES..]).as_bytes(),
        header_digest: *blake3::hash(&bytes[..HEADER_BYTES]).as_bytes(),
    };
    bytes.extend_from_slice(&encode_footer(footer));
    (bytes, footer)
}

fn counted_file(bytes: Vec<u8>) -> (ArtifactRangeFile, Arc<Counted>) {
    let metadata = ArtifactFile {
        bytes: bytes.len() as u64,
        digest: Digest::blake3(&bytes),
    };
    let source = Counted::new(bytes);
    (ArtifactRangeFile::new(metadata, source.clone()), source)
}

fn measure(
    file: &ArtifactRangeFile,
    source: &Counted,
    config: SnapshotConfig,
    footer: Footer,
    retain: bool,
) -> usize {
    source.reads.lock().unwrap().clear();
    let outcome = decode_artifact(file, config, footer, retain).unwrap();
    assert_eq!(outcome.records, footer.records);
    assert_eq!(
        outcome
            .data
            .as_ref()
            .map(|data| data.documents.len() as u64),
        retain.then_some(footer.records)
    );
    let reads = source.reads.lock().unwrap();
    let mut next = HEADER_BYTES as u64;
    for &(offset, length) in reads.iter() {
        assert_eq!(offset, next);
        assert!(length > 0 && length <= config.maximum_record_bytes as usize);
        next += length as u64;
    }
    assert_eq!(next, HEADER_BYTES as u64 + footer.payload_bytes);
    println!(
        "records={} retain={} calls={} payload_bytes={} largest_read={}",
        footer.records,
        u8::from(retain),
        reads.len(),
        footer.payload_bytes,
        reads.iter().map(|r| r.1).max().unwrap_or_default()
    );
    reads.len()
}

#[test]
fn scalar_window_payload_work() {
    let (bytes, footer) = encode((0..4096).map(record));
    let (file, source) = counted_file(bytes);
    for retain in [false, true] {
        assert_eq!(
            measure(&file, &source, SnapshotConfig::default(), footer, retain),
            1
        );
    }
}

#[test]
fn scalar_window_real_open_and_queries() {
    let (provider, config, descriptor, mut artifact) = fixture();
    let source = Counted::new(artifact_bytes(&artifact));
    artifact.files.get_mut(ARTIFACT_FILE).unwrap().source = source.clone();
    let index = provider.open_range(descriptor, &config, artifact).unwrap();
    let calls = source.reads.lock().unwrap().len();
    let tenant = TenantId::parse("tenant-a").unwrap();
    let exact = IndexQuery::Exact {
        tenant: tenant.clone(),
        field: "agent_id".into(),
        value: "代理-b".into(),
        snapshot: CommitSeq(5),
    };
    let range = IndexQuery::Range {
        tenant,
        field: "event_time".into(),
        lower: Some(OrderedScalar::Number(OrderedNumber::parse("150").unwrap())),
        upper: None,
        include_lower: true,
        include_upper: false,
        limit: 10,
        snapshot: CommitSeq(5),
    };
    for query in [exact, range] {
        let set = index.search(&query, &mut budget()).unwrap();
        assert_eq!(set.ids.len(), 1);
        assert_eq!(set.ids.iter().next().unwrap().as_str(), "memory-b");
    }
    assert_eq!(source.reads.lock().unwrap().len(), calls);
    println!("fixture_records=3 open_calls={calls} query_reads=0");
    assert_eq!(calls, 3);
}

fn small_config() -> SnapshotConfig {
    SnapshotConfig {
        maximum_record_bytes: 4096,
        ..SnapshotConfig::default()
    }
}

fn sized_record(length: usize) -> SnapshotRecord {
    let mut row = record(0);
    let fixed = row.encode().unwrap().len() - row.agent_id.len();
    row.agent_id = "a".repeat(length - fixed);
    assert_eq!(row.encode().unwrap().len(), length);
    row
}

#[test]
fn scalar_window_prefix_body_and_crc_crossings_use_one_pass() {
    for size in 4084..=4096 {
        let (bytes, footer) = encode([sized_record(size), record(1), record(2)]);
        let (file, source) = counted_file(bytes);
        for retain in [false, true] {
            let calls = measure(&file, &source, small_config(), footer, retain);
            assert!((2..=4).contains(&calls));
        }
    }
    let (bytes, footer) = encode((0..4096).map(record));
    let (file, source) = counted_file(bytes);
    assert!(measure(&file, &source, small_config(), footer, true) < 80);
    let (bytes, footer) = encode([]);
    let (file, source) = counted_file(bytes);
    assert_eq!(measure(&file, &source, small_config(), footer, true), 0);
}

#[test]
fn scalar_window_damage_in_the_last_record_and_trailing_prefix_is_rejected() {
    let (bytes, footer) = encode([sized_record(4096), record(1)]);
    for retain in [false, true] {
        for offset in [
            HEADER_BYTES,
            HEADER_BYTES + 4,
            HEADER_BYTES + 4 + 4096,
            bytes.len() - FOOTER_BYTES - 1,
        ] {
            let mut damaged = bytes.clone();
            damaged[offset] ^= 1;
            let (file, _) = counted_file(damaged);
            assert_eq!(
                decode_artifact(&file, small_config(), footer, retain)
                    .unwrap_err()
                    .code,
                "SCALAR_SNAPSHOT_CORRUPT"
            );
        }
        let (file, _) = counted_file(bytes.clone());
        let mut wrong_digest = footer;
        wrong_digest.payload_digest[0] ^= 1;
        assert!(decode_artifact(&file, small_config(), wrong_digest, retain).is_err());
        let mut truncated = footer;
        truncated.payload_bytes = 4106;
        let (file, source) = counted_file(bytes.clone());
        assert_eq!(
            decode_artifact(&file, small_config(), truncated, retain)
                .unwrap_err()
                .code,
            "SCALAR_SNAPSHOT_CORRUPT"
        );
        assert!(
            source
                .reads
                .lock()
                .unwrap()
                .iter()
                .all(|(at, n)| at + *n as u64 <= HEADER_BYTES as u64 + truncated.payload_bytes)
        );
    }
}

#[test]
fn scalar_window_propagates_first_refill_and_split_checksum_failures() {
    let (bytes, footer) = encode([sized_record(4096), record(1)]);
    for position in [0, 4096, 4100, 4104] {
        let source = Arc::new(Counted {
            bytes: BytesSource(bytes.clone()),
            reads: Mutex::default(),
            fail_at: Some(HEADER_BYTES as u64 + position),
        });
        let file = ArtifactRangeFile::new(
            ArtifactFile {
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
            },
            source.clone(),
        );
        let error = decode_artifact(&file, small_config(), footer, true).unwrap_err();
        assert_eq!(error.code, "SCALAR_SNAPSHOT_IO");
        assert_eq!(error.message, "window source failure");
        assert_eq!(
            source.reads.lock().unwrap().last().unwrap().0,
            HEADER_BYTES as u64 + position
        );
    }
}
