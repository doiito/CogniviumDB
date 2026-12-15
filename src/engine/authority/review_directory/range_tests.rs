use super::*;

const STATUSES: [Status; 4] = [
    Status::Committed,
    Status::ReviewRequired,
    Status::Rejected,
    Status::Expired,
];

#[test]
fn review_locator_range_agrees_with_numeric_filter_oracle_at_every_boundary() {
    let times = [
        i64::MIN,
        i64::MIN + 1,
        -2,
        -1,
        0,
        1,
        2,
        i64::MAX - 1,
        i64::MAX,
    ];
    let tenants = [[0; 32], [0x79; 32], [0xff; 32]];
    for tenant in tenants {
        for status in STATUSES {
            for first_index in 0..times.len() {
                for last_index in first_index..times.len() {
                    let first = times[first_index];
                    let last = times[last_index];
                    let range = KeyRange::new(tenant, status, first, last).unwrap();
                    assert!(range.lower_inclusive() < range.upper_exclusive());
                    for candidate_tenant in tenants {
                        for candidate_status in STATUSES {
                            for created_at in times {
                                for identity in [[0; 32], [0x79; 32], [0xff; 32]] {
                                    let key = Key::for_entry(
                                        Bindings {
                                            tenant: candidate_tenant,
                                            identity,
                                        },
                                        candidate_status,
                                        created_at,
                                    );
                                    let expected = candidate_tenant == tenant
                                        && candidate_status == status
                                        && first <= created_at
                                        && created_at <= last;
                                    let in_bounds = range.lower_inclusive() <= key.as_str()
                                        && key.as_str() < range.upper_exclusive();
                                    assert_eq!(in_bounds, expected);
                                    assert_eq!(
                                        range.validate_after(key.as_str()).is_ok(),
                                        expected
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn review_locator_range_cursor_rejects_noncanonical_shapes_and_comparison_sentinel() {
    let tenant = [0xab; 32];
    let range = KeyRange::new(tenant, Status::Expired, i64::MIN, i64::MAX).unwrap();
    let key = Key::for_entry(
        Bindings {
            tenant,
            identity: [0xcd; 32],
        },
        Status::Expired,
        0x0123_4567_89ab_cdef,
    );
    assert!(range.validate_after(range.lower_inclusive()).is_ok());
    assert_eq!(
        range.validate_after(range.upper_exclusive()),
        Err(FormatError::Cursor)
    );
    for length in 0..KEY_BYTES {
        assert_eq!(
            range.validate_after(&key.as_str()[..length]),
            Err(FormatError::Cursor)
        );
    }
    assert_eq!(
        range.validate_after(&format!("{}0", key.as_str())),
        Err(FormatError::Cursor)
    );
    assert_eq!(
        range.validate_after(&key.as_str().to_ascii_uppercase()),
        Err(FormatError::Cursor)
    );
    for index in 0..KEY_BYTES {
        let mut invalid = key.as_str().as_bytes().to_vec();
        invalid[index] = b'g';
        assert_eq!(
            range.validate_after(std::str::from_utf8(&invalid).unwrap()),
            Err(FormatError::Cursor)
        );
    }
    // Preserve the exact byte count with a valid multibyte UTF-8 substitution.
    let mut non_ascii = key.as_str().as_bytes().to_vec();
    non_ascii[TIME_OFFSET..TIME_OFFSET + 2].copy_from_slice("é".as_bytes());
    assert_eq!(
        range.validate_after(std::str::from_utf8(&non_ascii).unwrap()),
        Err(FormatError::Cursor)
    );
    // Uppercase hex can sort inside the range and is still noncanonical.
    let mut uppercase = key.as_str().as_bytes().to_vec();
    uppercase[IDENTITY_OFFSET] = b'C';
    let uppercase = std::str::from_utf8(&uppercase).unwrap();
    assert!(range.lower_inclusive() < uppercase && uppercase < range.upper_exclusive());
    assert_eq!(range.validate_after(uppercase), Err(FormatError::Cursor));
}

#[test]
fn review_locator_range_rejects_inverted_interval_and_redacts_extreme_bounds() {
    for (first, last) in [(1, 0), (0, -1), (i64::MAX, i64::MIN)] {
        assert!(matches!(
            KeyRange::new([0; 32], Status::ReviewRequired, first, last),
            Err(FormatError::Range)
        ));
    }
    let range = KeyRange::new([0xff; 32], Status::Expired, i64::MAX, i64::MAX).unwrap();
    let maximum = Key::for_entry(
        Bindings {
            tenant: [0xff; 32],
            identity: [0xff; 32],
        },
        Status::Expired,
        i64::MAX,
    );
    assert!(range.validate_after(maximum.as_str()).is_ok());
    assert_eq!(format!("{range:?}"), "ReviewLocatorRange([REDACTED])");
    assert_eq!(
        FormatError::Range.to_string(),
        "invalid review locator (Range)"
    );
    assert_eq!(
        FormatError::Cursor.to_string(),
        "invalid review locator (Cursor)"
    );
}
