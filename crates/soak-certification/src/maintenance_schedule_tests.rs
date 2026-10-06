use super::*;

#[test]
fn default_cadence_bootstraps_once_and_reuses_the_analytics_rotation() {
    let layout = IndexMaintenanceLayout::new(8, 2, 3).unwrap();
    for (ordinal, ordinary, bootstrap, analytics, commits) in [
        (1, None, None, AnalyticsMaintenance::NotDue, 0),
        (
            4,
            Some(0),
            Some(2),
            AnalyticsMaintenance::Separate { slot: 3 },
            9,
        ),
        (
            8,
            Some(1),
            None,
            AnalyticsMaintenance::Separate { slot: 3 },
            6,
        ),
        (
            12,
            Some(2),
            None,
            AnalyticsMaintenance::Separate { slot: 3 },
            6,
        ),
        (
            16,
            Some(3),
            None,
            AnalyticsMaintenance::ReuseRotation { slot: 3 },
            3,
        ),
        (
            32,
            Some(7),
            None,
            AnalyticsMaintenance::Separate { slot: 3 },
            6,
        ),
        (
            36,
            Some(0),
            None,
            AnalyticsMaintenance::Separate { slot: 3 },
            6,
        ),
        (
            48,
            Some(3),
            None,
            AnalyticsMaintenance::ReuseRotation { slot: 3 },
            3,
        ),
    ] {
        let schedule = layout.schedule(ordinal - 1, 4, 4).unwrap();
        assert_eq!(schedule.ordinary_slot(), ordinary);
        assert_eq!(schedule.bootstrap_slot(), bootstrap);
        assert_eq!(schedule.analytics(), analytics);
        assert_eq!(schedule.commit_count(), commits);
        assert_eq!(schedule.head_after(100).unwrap(), 100 + commits);
        assert!(schedule.additional_lifecycles() <= 2);
    }
}

#[test]
fn first_refresh_before_equal_or_after_source_and_disabled_cadence() {
    let layout = IndexMaintenanceLayout::new(8, 2, 3).unwrap();
    for (period, bootstrap, analytics) in [
        (3, Some(2), AnalyticsMaintenance::Separate { slot: 3 }),
        (12, None, AnalyticsMaintenance::Separate { slot: 3 }),
        (16, None, AnalyticsMaintenance::ReuseRotation { slot: 3 }),
        (17, None, AnalyticsMaintenance::Separate { slot: 3 }),
    ] {
        let first = layout.schedule(u64::from(period) - 1, 4, period).unwrap();
        assert_eq!(first.bootstrap_slot(), bootstrap);
        assert_eq!(first.analytics(), analytics);
        assert_eq!(
            layout
                .schedule(2 * u64::from(period) - 1, 4, period)
                .unwrap()
                .bootstrap_slot(),
            None
        );
    }
    for sequence in 0..128 {
        let disabled = layout.schedule(sequence, 4, 0).unwrap();
        assert_eq!(disabled.bootstrap_slot(), None);
        assert_eq!(disabled.analytics(), AnalyticsMaintenance::NotDue);
        assert_eq!(disabled.additional_lifecycles(), 0);
        assert_eq!(
            disabled.commit_count(),
            if (sequence + 1) % 4 == 0 { 3 } else { 0 }
        );
    }
}

#[test]
fn exhaustive_layouts_and_cadences_match_an_independent_state_machine() {
    // Oracle advances countdowns and a rotation cursor, not the planner's ordinal/division formulas.
    let mut checked = 0_u64;
    for slots in 2..=8 {
        for source in 0..slots - 1 {
            for analytics in source + 1..slots {
                let layout = IndexMaintenanceLayout::new(slots, source, analytics).unwrap();
                for index_period in 1..=8 {
                    for analytics_period in 0..=16 {
                        let windows = 2 * u64::from(slots) * u64::from(index_period)
                            + 2 * u64::from(analytics_period);
                        let mut index_remaining = index_period;
                        let mut analytics_remaining = analytics_period;
                        let mut cursor = 0;
                        let mut source_ready = false;
                        let mut bootstraps = 0;
                        let mut head = 0;
                        for sequence in 0..windows {
                            index_remaining -= 1;
                            let ordinary = if index_remaining == 0 {
                                index_remaining = index_period;
                                let slot = cursor;
                                cursor += 1;
                                if cursor == slots {
                                    cursor = 0;
                                }
                                if slot == source {
                                    source_ready = true;
                                }
                                Some(slot)
                            } else {
                                None
                            };
                            let due = if analytics_period == 0 {
                                false
                            } else {
                                analytics_remaining -= 1;
                                if analytics_remaining == 0 {
                                    analytics_remaining = analytics_period;
                                    true
                                } else {
                                    false
                                }
                            };
                            let bootstrap = if due && !source_ready {
                                source_ready = true;
                                bootstraps += 1;
                                Some(source)
                            } else {
                                None
                            };
                            let refresh = if !due {
                                AnalyticsMaintenance::NotDue
                            } else if ordinary == Some(analytics) {
                                AnalyticsMaintenance::ReuseRotation { slot: analytics }
                            } else {
                                AnalyticsMaintenance::Separate { slot: analytics }
                            };
                            let schedule = layout
                                .schedule(sequence, index_period, analytics_period)
                                .unwrap();
                            assert_eq!(
                                (
                                    schedule.ordinary_slot(),
                                    schedule.bootstrap_slot(),
                                    schedule.analytics()
                                ),
                                (ordinary, bootstrap, refresh)
                            );
                            let count = 3
                                * (u64::from(ordinary.is_some())
                                    + u64::from(bootstrap.is_some())
                                    + u64::from(due && ordinary != Some(analytics)));
                            assert_eq!(schedule.commit_count(), count);
                            assert_eq!(schedule.head_after(head).unwrap(), head + count);
                            head += count;
                            assert!(bootstraps <= 1 && count <= 9);
                            assert_eq!(
                                schedule,
                                layout
                                    .schedule(sequence, index_period, analytics_period)
                                    .unwrap()
                            );
                            checked += 1;
                        }
                    }
                }
            }
        }
    }
    assert!(checked > 500_000);
}

#[test]
fn invalid_layout_zero_period_and_large_ordinals_fail_closed() {
    for (slots, source, analytics) in [
        (0, 0, 0),
        (1, 0, 0),
        (8, 3, 3),
        (8, 4, 3),
        (8, 2, 8),
        (65, 0, 1),
        (255, 0, 1),
    ] {
        assert!(IndexMaintenanceLayout::new(slots, source, analytics).is_err());
    }
    let layout = IndexMaintenanceLayout::new(8, 2, 3).unwrap();
    assert!(layout.schedule(0, 0, 0).is_err());
    assert!(layout.schedule(0, 0, 4).is_err());
    assert!(layout.schedule(u64::MAX, 4, 0).is_err());
    assert!(layout.schedule(u64::MAX, 4, 4).is_err());
    let largest = layout.schedule(u64::MAX - 1, u32::MAX, u32::MAX).unwrap();
    assert_eq!(largest.ordinary_slot(), Some(0));
    assert_eq!(largest.bootstrap_slot(), None);
    assert_eq!(
        largest.analytics(),
        AnalyticsMaintenance::Separate { slot: 3 }
    );
    assert_eq!(largest.commit_count(), 6);
    assert_eq!(largest.head_after(u64::MAX - 6).unwrap(), u64::MAX);
    assert!(largest.head_after(u64::MAX - 5).is_err());
    let maximum_layout = IndexMaintenanceLayout::new(64, 62, 63).unwrap();
    let first = maximum_layout
        .schedule(u64::from(u32::MAX) - 1, u32::MAX, u32::MAX)
        .unwrap();
    assert_eq!(first.ordinary_slot(), Some(0));
    assert_eq!(first.bootstrap_slot(), Some(62));
    assert_eq!(first.commit_count(), 9);
    let idle = layout.schedule(0, 4, 0).unwrap();
    assert_eq!(idle.head_after(u64::MAX).unwrap(), u64::MAX);
}
