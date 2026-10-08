use super::*;

#[test]
fn zero_and_full_capacity_refuse_before_snapshot_or_clock() {
    let mut zero = PhaseTimeline::<u64, 0>::new();
    assert_eq!(
        zero.capture("zero", || panic!("no snapshot")),
        Err(CaptureError::Full)
    );
    assert_eq!(zero.marks().count(), 0);
    let mut one = PhaseTimeline::<u64, 1>::new();
    one.capture("one", || 7).unwrap();
    let previous = *one.marks().next().unwrap();
    assert_eq!(
        one.capture_with("full", || panic!("no snapshot"), || panic!("no clock")),
        Err(CaptureError::Full)
    );
    assert_eq!(one.marks().copied().collect::<Vec<_>>(), [previous]);
}

#[test]
fn exact_injected_clock_preserves_elapsed_and_capture_cost() {
    let mut timeline = PhaseTimeline::<u64, 2>::new();
    let origin = timeline.origin;
    let mut clock = [
        origin + Duration::from_nanos(3),
        origin + Duration::from_nanos(8),
    ]
    .into_iter();
    timeline
        .capture_with("first", || 19, || clock.next().unwrap())
        .unwrap();
    let mut clock = [
        origin + Duration::from_nanos(11),
        origin + Duration::from_nanos(13),
    ]
    .into_iter();
    timeline
        .capture_with("second", || 23, || clock.next().unwrap())
        .unwrap();
    let marks: Vec<_> = timeline.marks().collect();
    assert_eq!(marks[0].label, "first");
    assert_eq!(marks[0].snapshot, 19);
    assert_eq!(marks[0].elapsed, Duration::from_nanos(8));
    assert_eq!(marks[0].capture_elapsed, Duration::from_nanos(5));
    assert_eq!(marks[1].snapshot, 23);
    assert_eq!(marks[1].elapsed, Duration::from_nanos(13));
    assert_eq!(marks[1].capture_elapsed, Duration::from_nanos(2));
}

#[test]
fn regressing_clock_does_not_commit_or_overwrite_previous_mark() {
    let mut timeline = PhaseTimeline::<u64, 2>::new();
    let origin = timeline.origin;
    assert_eq!(
        timeline.capture_with(
            "before-origin",
            || panic!("not observed"),
            || origin - Duration::from_nanos(1)
        ),
        Err(CaptureError::NonMonotonic)
    );
    let mut clock = [origin, origin - Duration::from_nanos(1)].into_iter();
    assert_eq!(
        timeline.capture_with("bad-end", || 1, || clock.next().unwrap()),
        Err(CaptureError::NonMonotonic)
    );
    assert_eq!(timeline.marks().count(), 0);
    let mut clock = [origin, origin + Duration::from_nanos(5)].into_iter();
    timeline
        .capture_with("valid", || 2, || clock.next().unwrap())
        .unwrap();
    assert_eq!(
        timeline.capture_with(
            "overlap",
            || panic!("not observed"),
            || origin + Duration::from_nanos(4)
        ),
        Err(CaptureError::NonMonotonic)
    );
    assert_eq!(timeline.marks().count(), 1);
    assert_eq!(timeline.marks().next().unwrap().snapshot, 2);
}

#[test]
fn snapshots_are_owned_copies_and_layout_is_fixed() {
    let mut source = [7u64; 8];
    let mut timeline = PhaseTimeline::<[u64; 8], 2>::new();
    let before = std::mem::size_of_val(&timeline);
    timeline.capture("a", || source).unwrap();
    source[0] = 99;
    timeline.capture("b", || source).unwrap();
    assert_eq!(timeline.marks().next().unwrap().snapshot[0], 7);
    assert_eq!(timeline.marks().last().unwrap().snapshot[0], 99);
    assert_eq!(std::mem::size_of_val(&timeline), before);
}
