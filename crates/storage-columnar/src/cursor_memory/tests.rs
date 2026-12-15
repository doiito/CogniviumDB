use super::*;

fn dictionary(values: &[&str]) -> Vec<u8> {
    crate::dictionary::encode(&values.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap()
}

#[test]
fn header_plan_counts_unused_dictionary_entries_and_checks_overflow() {
    let limits = ColumnarLimits::default();
    let short = dictionary(&["a"]);
    let long = "z".repeat(4096);
    let unused = dictionary(&["a", &long]);
    let types = dictionary(&["type"]);
    let a = header_memory_plan(&short, &types, 8, &limits).unwrap();
    let b = header_memory_plan(&unused, &types, 8, &limits).unwrap();
    assert!(b.peak_bytes() > a.peak_bytes() + 8 * 4096);
    assert!(b.retained_bytes() > a.retained_bytes());
    assert!(b.peak_bytes() > b.retained_bytes());
    assert_eq!(
        size_of::<Option<HeaderMemoryPlan>>(),
        size_of::<Option<usize>>()
    );
    assert_eq!(
        crate::dictionary::maximum_value_bytes(&unused, 8, 4096).unwrap(),
        4096
    );
    assert_eq!(
        header_memory_plan(&short, &types, usize::MAX, &limits)
            .unwrap_err()
            .code,
        "COLUMNAR_LIMIT"
    );
}

#[test]
fn header_plan_rejects_every_truncation_noncanonical_utf8_and_tail_before_allocation() {
    let limits = ColumnarLimits::default();
    let valid = dictionary(&["a", "unicode-观察"]);
    let types = dictionary(&["type"]);
    for end in 0..valid.len() {
        assert!(header_memory_plan(&valid[..end], &types, 2, &limits).is_err());
    }
    for mut bytes in [
        dictionary(&["z", "a"]),
        dictionary(&["a", "a"]),
        dictionary(&[""]),
    ] {
        assert!(header_memory_plan(&bytes, &types, 2, &limits).is_err());
        bytes.push(0);
        assert!(header_memory_plan(&bytes, &types, 2, &limits).is_err());
    }
    let mut utf8 = dictionary(&["a"]);
    utf8[8] = 0xff;
    assert!(header_memory_plan(&utf8, &types, 2, &limits).is_err());
    let mut tail = valid;
    tail.push(0);
    assert!(header_memory_plan(&tail, &types, 2, &limits).is_err());
    assert!(header_memory_plan(&dictionary(&["a", "b"]), &types, 1, &limits).is_err());
}
