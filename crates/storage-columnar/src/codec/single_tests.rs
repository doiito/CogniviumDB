use super::*;
use crate::model::RowHeader;

type Columns = [Vec<u8>; AUTHORITY_COLUMN_COUNT];

#[derive(Default)]
struct Comparison {
    accepted: usize,
    rejected: usize,
    results: blake3::Hasher,
}

impl Comparison {
    fn check(&mut self, data: &Columns, rows: usize, limits: &ColumnarLimits) -> bool {
        let columns = std::array::from_fn(|i| data[i].as_slice());
        let bytes = data[8].len();
        let expected = decode_header_rows(columns, bytes, rows, limits);
        let result = decode_authority_headers(columns, bytes, rows, limits);
        assert_eq!(result, expected, "input {data:?}, {rows} rows, {limits:?}");
        self.results.update(format!("{result:?}\n").as_bytes());
        if result.is_ok() {
            self.accepted += 1;
        } else {
            self.rejected += 1;
        }
        result.is_ok()
    }
}

fn row(key: &str, seq: u64, operation: RowOperation, payload: &[u8]) -> PhysicalRow {
    PhysicalRow {
        resource_id: ResourceId::parse(key).unwrap(),
        commit_seq: CommitSeq(seq),
        type_url: "type/记录".to_owned(),
        schema_version: u32::MAX,
        operation,
        payload: payload.to_vec(),
    }
}

#[test]
fn authority_headers_match_full_decoder_on_both_valid_and_damaged_columns() {
    let mut comparison = Comparison::default();
    let limits = ColumnarLimits::default();
    let put = row("键", 128, RowOperation::Put, b"abc");
    let delete = row("键", u64::MAX, RowOperation::Delete, b"");
    for original in [
        &put,
        &delete,
        &row("x", 0, RowOperation::Put, b""),
        &row(&"中文".repeat(160), 127, RowOperation::Put, b"x"),
    ] {
        let data = encode_authority_columns(std::slice::from_ref(original)).unwrap();
        let exact = ColumnarLimits {
            max_resource_id_bytes: original.resource_id.as_str().len(),
            max_type_url_bytes: original.type_url.len(),
            max_payload_bytes: original.payload.len(),
            ..limits.clone()
        };
        assert!(comparison.check(&data, 1, &exact));
        let columns = std::array::from_fn(|i| data[i].as_slice());
        let (headers, ranges) =
            decode_authority_headers(columns, data[8].len(), 1, &exact).unwrap();
        drop(data);
        assert_eq!(headers, [RowHeader::from(original)]);
        assert_eq!(
            ranges.as_slice(),
            std::slice::from_ref(&(0..original.payload.len()))
        );
    }

    let data = encode_authority_columns(std::slice::from_ref(&put)).unwrap();
    for index in 0..8 {
        let mut input = data.clone();
        for length in 0..data[index].len() {
            input[index].truncate(length);
            assert!(!comparison.check(&input, 1, &limits));
            input[index].clone_from(&data[index]);
            for bit in 0..8 {
                input[index][length] ^= 1 << bit;
                comparison.check(&input, 1, &limits);
                input[index][length] ^= 1 << bit;
            }
        }
        input[index].push(0);
        assert!(!comparison.check(&input, 1, &limits));
        input[index].clear();
        for other in index + 1..8 {
            let mut pair = input.clone();
            pair[other].clear();
            assert!(!comparison.check(&pair, 1, &limits));
        }
    }
    for index in [0, 2] {
        let mut input = data.clone();
        input[index] = 0u32.to_le_bytes().to_vec();
        assert!(!comparison.check(&input, 1, &limits));
        input[index].push(0);
        assert!(!comparison.check(&input, 1, &limits));
        input[index] = dictionary::encode(&[" ".to_owned()]).unwrap();
        assert!(!comparison.check(&input, 1, &limits));
    }
    for reduced in [
        ColumnarLimits {
            max_resource_id_bytes: 2,
            ..limits.clone()
        },
        ColumnarLimits {
            max_type_url_bytes: 1,
            ..limits.clone()
        },
        ColumnarLimits {
            max_payload_bytes: 2,
            ..limits.clone()
        },
    ] {
        assert!(!comparison.check(&data, 1, &reduced));
    }
    let mut input = data.clone();
    input[4] = vec![0x80; 10];
    assert!(!comparison.check(&input, 1, &limits));
    let mut input = data.clone();
    input[8].clear();
    assert!(!comparison.check(&input, 1, &limits));
    let mut input = data;
    input[6][0] = 0;
    assert!(!comparison.check(&input, 1, &limits));

    let mut versions = encode_authority_columns(&[put, delete]).unwrap();
    assert!(comparison.check(&versions, 2, &limits));
    versions[4] = vec![1, 0];
    assert!(!comparison.check(&versions, 2, &limits));
    println!(
        "accepted={} rejected={} results={}",
        comparison.accepted,
        comparison.rejected,
        comparison.results.finalize()
    );
}
