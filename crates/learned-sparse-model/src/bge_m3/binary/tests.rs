use super::*;
use BgeM3Precision::*;
use cognivium_common::Deadline;
use std::time::Duration;

fn pipeline(limit: u32) -> BgeM3 {
    BgeM3::from_sha256(&"a".repeat(64), &"b".repeat(64), &"c".repeat(64), limit).unwrap()
}
fn budget(n: usize) -> ResourceBudget {
    ResourceBudget::new(n, 0, Deadline::after(Duration::from_secs(1)))
}
const TEXT: &str = "中文Ｘ";
fn example(m: &BgeM3) -> (Vec<f32>, BgeM3SparseRow) {
    let mut dense = vec![-0.; BGE_M3_DIMENSIONS];
    dense[0] = 0.3;
    dense[1] = -0.2;
    let row = m
        .encode_row(
            TEXT,
            &[0, 4, 132, 250001, 2],
            &[1; 5],
            &[0., 1., 0.333, 0.125, 0.],
            &mut budget(5),
        )
        .unwrap();
    (dense.clone(), row.bind_dense(&dense).unwrap())
}

#[test]
fn exact_wire_digest_minimal_deltas_and_work() {
    let model = pipeline(5);
    let (vector, row) = example(&model);
    let work = BGE_M3_DIMENSIONS + 3;
    assert!(
        model
            .encode_pair(TEXT, &vector, &row, F32, &mut budget(work - 1))
            .is_err()
    );
    let mut b = budget(work);
    let blob = model.encode_pair(TEXT, &vector, &row, F32, &mut b).unwrap();
    assert_eq!(b.remaining_candidates(), 0);
    assert_eq!(blob.len(), 120 + 4096 + 3 * 4 + 6);
    assert_eq!(&blob[..12], b"CGVBGM02\0\0\0\0");
    assert_eq!(&blob[12..24], &[9, 0, 0, 0, 5, 0, 0, 0, 3, 0, 0, 0]);
    assert_eq!(&blob[56..88], blake3::hash(TEXT.as_bytes()).as_bytes());
    let d = HEADER + 4096;
    assert_eq!(blob[d], 4);
    assert_eq!(&blob[d + 5..d + 7], &[128, 1]);
    assert_eq!(&blob[d + 11..d + 14], &[141, 160, 15]);
    assert!(
        model
            .decode_pair(TEXT, &blob, F32, &mut budget(work - 1))
            .is_err()
    );
    let mut b = budget(work);
    let (values, decoded) = model.decode_pair(TEXT, &blob, F32, &mut b).unwrap();
    assert_eq!(b.remaining_candidates(), 0);
    assert!(
        values
            .iter()
            .zip(&vector)
            .all(|(a, b)| a.to_bits() == b.to_bits())
    );
    assert_eq!(decoded.as_embedding(), row.as_embedding());
    assert_eq!(decoded.source_blake3(), row.source_blake3());
    assert_eq!(decoded.dense_blake3(), row.dense_blake3());
    assert_eq!(
        model
            .encode_pair(TEXT, &values, &decoded, F32, &mut budget(work))
            .unwrap(),
        blob
    );
    assert!(
        model
            .encode_pair("中文Ｙ", &vector, &row, F32, &mut budget(work))
            .is_err()
    );
    let mut changed = vector;
    changed.swap(0, 1);
    assert!(
        model
            .encode_pair(TEXT, &changed, &row, F32, &mut budget(work))
            .is_err()
    );
}

fn resign(body: &[u8]) -> Vec<u8> {
    let mut blob = body.to_vec();
    blob.extend(blake3::hash(body).as_bytes());
    blob
}
#[test]
fn malformed_even_with_fresh_checksums_is_rejected() {
    let model = pipeline(5);
    let (vector, row) = example(&model);
    let blob = model
        .encode_pair(TEXT, &vector, &row, F32, &mut budget(2048))
        .unwrap();
    let reject = |bytes: &[u8]| {
        assert!(
            model
                .decode_pair(TEXT, bytes, F32, &mut budget(2048))
                .is_err()
        )
    };
    for end in 0..blob.len() {
        reject(&blob[..end]);
    }
    reject(&[blob.as_slice(), blob.as_slice()].concat());
    let mut broken = blob.clone();
    broken[HEADER] ^= 1;
    reject(&broken);
    assert!(
        model
            .decode_pair("中文Ｙ", &blob, F32, &mut budget(2048))
            .is_err()
    );
    assert!(
        pipeline(6)
            .decode_pair(TEXT, &blob, F32, &mut budget(2048))
            .is_err()
    );
    let body = &blob[..blob.len() - FOOTER];
    let d = HEADER + 4096;
    for (offset, bytes) in [
        (0, &[1][..]),
        (9, &[1]),
        (8, &[1]),
        (12, &[1]),
        (16, &[4]),
        (20, &[255, 255, 255, 255]),
        (24, &[blob[24] ^ 1]),
        (56, &[blob[56] ^ 1]),
        (HEADER, &f32::NAN.to_le_bytes()),
        (d, &[0]),
        (d, &[2]),
        (d + 1, &(-1f32).to_le_bytes()),
        (d + 5, &[128, 0]),
        (d + 11, &[255, 255, 127]),
        (d + 11, &[129, 129, 129]),
    ] {
        let mut change = body.to_vec();
        change[offset..offset + bytes.len()].copy_from_slice(bytes);
        reject(&resign(&change));
    }
    reject(&resign(&[body, &[0]].concat()));
    reject(&resign(&body[..body.len() - 1]));
}

#[test]
fn half_is_explicit_and_must_preserve_support() {
    let m = pipeline(5);
    let (dense, row) = example(&m);
    let packed = m
        .encode_pair(TEXT, &dense, &row, F16, &mut budget(2048))
        .unwrap();
    assert!(
        m.decode_pair(TEXT, &packed, F32, &mut budget(2048))
            .is_err()
    );
    let (quantized, sparse) = m
        .decode_pair(TEXT, &packed, F16, &mut budget(2048))
        .unwrap();
    for (actual, expected) in quantized.iter().zip(&dense) {
        assert!((actual - expected).abs() < 0.0001);
    }
    assert_eq!(sparse.as_embedding().entries.len(), 3);
    assert_eq!(
        sparse.dense_blake3(),
        Some(&dense_digest(&quantized).unwrap())
    );
    assert_eq!(
        m.encode_pair(TEXT, &quantized, &sparse, F16, &mut budget(2048))
            .unwrap(),
        packed
    );
    for v in [f32::MAX, f32::MIN_POSITIVE] {
        let bad = m
            .encode_row(TEXT, &[0, 4, 2], &[1; 3], &[0., v, 0.], &mut budget(3))
            .unwrap()
            .bind_dense(&dense)
            .unwrap();
        assert!(
            m.encode_pair(TEXT, &dense, &bad, F16, &mut budget(2048))
                .is_err()
        );
        let bad_dense = vec![v; BGE_M3_DIMENSIONS];
        let empty = m
            .encode_row(TEXT, &[0, 2], &[1; 2], &[0., 0.], &mut budget(2))
            .unwrap()
            .bind_dense(&bad_dense)
            .unwrap();
        assert!(
            m.encode_pair(TEXT, &bad_dense, &empty, F16, &mut budget(2048))
                .is_err()
        );
        let lossless = m
            .encode_pair(TEXT, &bad_dense, &empty, F32, &mut budget(2048))
            .unwrap();
        assert!(
            m.decode_pair(TEXT, &lossless, F32, &mut budget(2048))
                .unwrap()
                .1
                .as_embedding()
                .entries
                .is_empty()
        );
    }
}
