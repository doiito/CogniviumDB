use super::*;

#[test]
fn descriptors_are_unique_ordered_and_match_the_frozen_contract() {
    let descriptors = control_format_descriptors();
    let expected = [
        (1, Some(1), 512),
        (1, Some(0), 512),
        (1, Some(2), 13_312),
        (1, Some(0), 512),
        (1, Some(1), 13_312),
        (1, Some(0), 512),
        (1, Some(0), 1_024),
        (1, Some(1), 131_072),
        (1, None, 64),
    ];
    for (index, (descriptor, (major, minor, maximum))) in
        descriptors.iter().zip(expected).enumerate()
    {
        assert_eq!(usize::from(descriptor.kind as u8), index + 1);
        assert_eq!(
            (
                descriptor.major(),
                descriptor.minor(),
                descriptor.maximum_bytes()
            ),
            (major, minor, maximum)
        );
        assert_eq!(
            matches!(
                descriptor.layout,
                ControlFormatLayout::BoundedCanonicalJson { .. }
            ),
            index == 7
        );
    }
    // Independent literal bytes freeze tags, version encoding, LE lengths and order.
    let canonical = b"cognivium-soak-control-format-set-v1\0\x09\0\0\0\
        \x01\x02\x01\0\x01\0\x01\0\x02\0\0\
        \x02\x02\x01\0\0\0\x01\0\x02\0\0\
        \x03\x02\x01\0\x02\0\x01\0\x34\0\0\
        \x04\x02\x01\0\0\0\x01\0\x02\0\0\
        \x05\x02\x01\0\x01\0\x01\0\x34\0\0\
        \x06\x02\x01\0\0\0\x01\0\x02\0\0\
        \x07\x02\x01\0\0\0\x01\0\x04\0\0\
        \x08\x02\x01\0\x01\0\x02\0\0\x02\0\
        \x09\x01\x01\0\x01\x40\0\0\0";
    assert_eq!(
        control_formats_digest(),
        *blake3::hash(canonical).as_bytes()
    );
}

#[test]
fn every_descriptor_field_participates_in_the_identity() {
    let expected = control_formats_digest();
    for index in 0..DESCRIPTORS.len() {
        for field in 0..5 {
            let mut changed = DESCRIPTORS;
            let entry = &mut changed[index];
            match field {
                0 => entry.kind = DESCRIPTORS[(index + 1) % DESCRIPTORS.len()].kind,
                1 => {
                    entry.version = ControlFormatVersion::MajorMinor {
                        major: entry.major() + 1,
                        minor: entry.minor().unwrap_or(0),
                    }
                }
                2 => {
                    entry.version = ControlFormatVersion::MajorMinor {
                        major: entry.major(),
                        minor: entry.minor().unwrap_or(0) + 1,
                    }
                }
                3 => {
                    entry.layout = match entry.layout {
                        ControlFormatLayout::FixedBinary { bytes } => {
                            ControlFormatLayout::FixedBinary { bytes: bytes + 1 }
                        }
                        ControlFormatLayout::BoundedCanonicalJson { maximum_bytes } => {
                            ControlFormatLayout::BoundedCanonicalJson {
                                maximum_bytes: maximum_bytes + 1,
                            }
                        }
                    }
                }
                4 => {
                    entry.layout = match entry.layout {
                        ControlFormatLayout::FixedBinary { bytes } => {
                            ControlFormatLayout::BoundedCanonicalJson {
                                maximum_bytes: bytes,
                            }
                        }
                        ControlFormatLayout::BoundedCanonicalJson { maximum_bytes } => {
                            ControlFormatLayout::FixedBinary {
                                bytes: maximum_bytes,
                            }
                        }
                    }
                }
                _ => unreachable!(),
            }
            assert_ne!(
                digest_descriptors(&changed),
                expected,
                "member {index} field {field}"
            );
        }
    }
    let mut changed = DESCRIPTORS;
    changed.swap(0, 1);
    assert_ne!(digest_descriptors(&changed), expected);
    changed = DESCRIPTORS;
    changed[8].version = ControlFormatVersion::MajorMinor { major: 1, minor: 0 };
    assert_ne!(digest_descriptors(&changed), expected);
}
