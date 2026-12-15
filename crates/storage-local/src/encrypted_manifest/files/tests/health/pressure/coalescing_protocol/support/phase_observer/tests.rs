use super::*;
use std::io::Read;
use std::sync::Barrier;

#[test]
fn maximum_counter_frames_remain_complete_with_real_competing_pipe_writers() {
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let context = Context {
        phase: usize::MAX,
        later_unbounded: true,
        original: Deadline::after(std::time::Duration::from_secs(2)),
        started: Instant::now(),
        root: "\0".repeat(256),
        root_truncated: true,
        io: governor.snapshot_observer(),
    };
    let mut snapshot = governor.snapshot().unwrap();
    snapshot.device_label = "\0".repeat(32);
    snapshot.inflight_operations = usize::MAX;
    snapshot.inflight_bytes = u64::MAX;
    snapshot.peak_inflight_operations = usize::MAX;
    snapshot.max_inflight_operations = usize::MAX;
    snapshot.max_inflight_bytes = u64::MAX;
    snapshot.max_request_bytes = u64::MAX;
    snapshot.max_queued_operations = usize::MAX;
    for counters in snapshot.classes.values_mut() {
        counters.queued = usize::MAX;
        counters.inflight_operations = usize::MAX;
        counters.admitted_total = u64::MAX;
        counters.completed_total = u64::MAX;
        counters.wait_micros_total = u64::MAX;
        counters.service_micros_total = u64::MAX;
        counters.timed_out_total = u64::MAX;
    }
    let capacity = &mut snapshot.capacity;
    capacity.reserved_bytes = u64::MAX;
    capacity.peak_reserved_bytes = u64::MAX;
    capacity.observations = u64::MAX;
    capacity.admissions = u64::MAX;
    capacity.rejections = u64::MAX;
    capacity.last_available_bytes = u64::MAX;
    capacity.last_required_bytes = u64::MAX;
    capacity.last_emergency_reserve_bytes = u64::MAX;
    let mut row = context.row(
        "provider_enter",
        Some(Event(true, u8::MAX)),
        Some(usize::MAX),
        Some(true),
        Some(compact_io(snapshot)),
        None,
    );
    for name in ["remaining_ns", "elapsed_ns", "utc_ns", "pid", "os_tid"] {
        row[name] = serde_json::json!(u64::MAX);
    }
    row["thread"] = serde_json::json!(format!("ThreadId({})", u64::MAX));
    let (mut reader, writer) = std::io::pipe().unwrap();
    let receive = std::thread::spawn(move || {
        let mut bytes = String::new();
        reader.read_to_string(&mut bytes).unwrap();
        bytes
    });
    let barrier = Arc::new(Barrier::new(4));
    let mut senders = Vec::new();
    // Multiple writers and enough data to exercise pipe backpressure, with
    // independent libtest-like status output sharing the same pipe.
    for producer in 0..3 {
        let mut writer = writer.try_clone().unwrap();
        let mut row = row.clone();
        let barrier = barrier.clone();
        senders.push(std::thread::spawn(move || {
            barrier.wait();
            for sequence in 0..64 {
                row["producer"] = serde_json::json!(producer);
                row["sequence"] = serde_json::json!(sequence);
                write_record(&mut writer, &row);
            }
        }));
    }
    let mut status_writer = writer.try_clone().unwrap();
    senders.push(std::thread::spawn(move || {
        barrier.wait();
        for sequence in 0..128 {
            status_writer
                .write_all(format!("test status-{sequence} ... ok\n").as_bytes())
                .unwrap();
        }
    }));
    drop(writer);
    for sender in senders {
        sender.join().unwrap();
    }
    let bytes = receive.join().unwrap();
    let mut seen = std::collections::BTreeSet::new();
    let mut statuses = 0;
    for line in bytes.lines() {
        if let Some(json) = line.strip_prefix("PRESSURE_PHASE_TRACE ") {
            let row: serde_json::Value = serde_json::from_str(json).unwrap();
            assert!(line.len() < MAXIMUM_FRAME_BYTES);
            assert!(seen.insert((
                row["producer"].as_u64().unwrap(),
                row["sequence"].as_u64().unwrap()
            )));
        } else {
            assert!(line.starts_with("test status-") && line.ends_with(" ... ok"));
            statuses += 1;
        }
    }
    assert_eq!(seen.len(), 3 * 64);
    assert_eq!(statuses, 128);
}
