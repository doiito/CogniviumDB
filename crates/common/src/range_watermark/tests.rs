use super::*;

#[test]
fn boundaries_normalization_old_roots_and_regression_are_explicit() {
    let initial = RangeWatermarks::<String, u64>::uniform(2, 8).unwrap();
    let span = KeyRange::new(Some("a".into()), Some("键".into())).unwrap();
    let advanced = initial.advance(&span, 7).unwrap();
    assert_eq!(advanced.bands().len(), 3);
    for (key, expected) in [("", 2), ("a", 7), ("b", 7), ("键", 2), ("😀", 2)] {
        assert_eq!(initial.watermark(&key.into()), 2);
        assert_eq!(advanced.watermark(&key.into()), expected);
    }
    let noop = advanced.advance(&span, 7).unwrap();
    assert!(Arc::ptr_eq(&noop.bands, &advanced.bands));
    assert_eq!(
        advanced.advance(&KeyRange::all(), 6).unwrap_err().code,
        "RANGE_WATERMARK_REGRESSION"
    );
    let unified = advanced.advance(&KeyRange::all(), 7).unwrap();
    assert_eq!(unified.bands().len(), 1);
    assert_eq!((unified.minimum(), unified.maximum()), (7, 7));
    assert!(unified.dominates_on(&advanced, &KeyRange::all()));
    assert!(unified.agrees_on(&advanced, &span));
    assert!(!unified.agrees_on(&advanced, &KeyRange::all()));
    assert!(KeyRange::new(Some(3), Some(3)).is_err());
    assert!(KeyRange::new(Some(4), Some(3)).is_err());
    assert!(KeyRange::new(None, Some(3)).unwrap().contains(&2));
    assert!(!KeyRange::new(None, Some(3)).unwrap().contains(&3));
    assert!(KeyRange::new(Some(3), None).unwrap().contains(&3));
}

#[test]
fn malformed_wire_coverage_and_capacity_fail_without_mutation() {
    type Band = WatermarkBand<u8, u64>;
    let valid = vec![
        Band {
            start: None,
            end: Some(3),
            watermark: 1,
        },
        Band {
            start: Some(3),
            end: None,
            watermark: 2,
        },
    ];
    for malformed in [
        Vec::new(),
        vec![Band {
            start: Some(1),
            end: None,
            watermark: 1,
        }],
        vec![Band {
            start: None,
            end: Some(3),
            watermark: 1,
        }],
        vec![
            Band {
                start: None,
                end: None,
                watermark: 1,
            },
            Band {
                start: None,
                end: None,
                watermark: 2,
            },
        ],
        vec![
            valid[0].clone(),
            Band {
                start: Some(4),
                end: None,
                watermark: 2,
            },
        ],
        vec![
            valid[0].clone(),
            Band {
                start: Some(2),
                end: None,
                watermark: 2,
            },
        ],
        vec![
            valid[0].clone(),
            Band {
                start: Some(3),
                end: None,
                watermark: 1,
            },
        ],
    ] {
        assert!(RangeWatermarks::from_bands(malformed, 8).is_err());
    }
    assert!(RangeWatermarks::from_bands(valid.clone(), 1).is_err());
    assert!(RangeWatermarks::<u8, u64>::uniform(0, usize::MAX).is_err());
    assert!(RangeWatermarks::<u8, u64>::uniform(0, 0).is_err());
    let map = RangeWatermarks::from_bands(valid.clone(), 2).unwrap();
    assert_eq!(
        map.advance(&KeyRange::new(Some(1), Some(2)).unwrap(), 3)
            .unwrap_err()
            .code,
        "RANGE_COVERAGE_LIMIT"
    );
    assert_eq!(map.bands(), valid);
    // Final canonical size is the limit; do not reject because len+2 exceeds it.
    let merged = map
        .advance(&KeyRange::new(None, Some(4)).unwrap(), 2)
        .unwrap();
    assert_eq!(merged.bands().len(), 1);
    let json = serde_json::to_string(&valid).unwrap();
    let decoded: Vec<Band> = serde_json::from_str(&json).unwrap();
    assert_eq!(
        RangeWatermarks::from_bands(decoded, 2).unwrap().bands(),
        valid
    );
}

#[test]
fn randomized_updates_and_comparisons_match_every_discrete_key() {
    let mut map = RangeWatermarks::<u8, u64>::uniform(0, 17).unwrap();
    let mut oracle = [0u64; 256];
    let mut seed = 0x912ce1a582ba73u64;
    for _ in 0..2048 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let a = 1 + (seed % 23) as u8;
        let b = 1 + ((seed >> 8) % 23) as u8;
        let start = (seed & 15 != 0).then_some(a.min(b));
        let end = ((seed >> 4) & 15 != 0).then_some(a.max(b) + 1);
        let range = KeyRange::new(start, end).unwrap();
        let affected_max = (0..=255u8)
            .filter(|key| range.contains(key))
            .map(|key| oracle[key as usize])
            .max()
            .unwrap();
        let target = if seed & 1 == 0 {
            affected_max + 1 + (seed >> 16) % 4
        } else {
            affected_max.saturating_sub((seed >> 16) % 4)
        };
        let old = map.clone();
        let before = oracle;
        let regression =
            (0..=255u8).any(|key| range.contains(&key) && oracle[key as usize] > target);
        let mut candidate = oracle;
        for key in 0..=255u8 {
            if range.contains(&key) {
                candidate[key as usize] = target;
            }
        }
        let band_count = 1 + candidate
            .windows(2)
            .filter(|pair| pair[0] != pair[1])
            .count();
        match map.advance(&range, target) {
            Ok(next) => {
                assert!(!regression && band_count <= 17);
                oracle = candidate;
                map = next;
            }
            Err(error) => {
                assert_eq!(
                    error.code,
                    if regression {
                        "RANGE_WATERMARK_REGRESSION"
                    } else {
                        "RANGE_COVERAGE_LIMIT"
                    }
                );
                assert!(regression || band_count > 17);
                assert!(Arc::ptr_eq(&map.bands, &old.bands));
            }
        }
        for key in 0..=255u8 {
            assert_eq!(map.watermark(&key), oracle[key as usize]);
            assert_eq!(old.watermark(&key), before[key as usize]);
        }
        assert_eq!(
            map.bands().len(),
            1 + oracle.windows(2).filter(|pair| pair[0] != pair[1]).count()
        );
        assert_eq!(map.minimum(), *oracle.iter().min().unwrap());
        assert_eq!(map.maximum(), *oracle.iter().max().unwrap());
        assert!(map.dominates_on(&old, &KeyRange::all()));
        assert_eq!(
            map.agrees_on(&old, &range),
            (0..=255u8)
                .filter(|key| range.contains(key))
                .all(|key| oracle[key as usize] == before[key as usize])
        );
        assert_eq!(old.dominates_on(&map, &range), map.agrees_on(&old, &range));
    }
}
