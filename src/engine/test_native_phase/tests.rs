use super::*;
use std::{
    collections::BTreeSet,
    io::Read,
    sync::{Arc, Barrier},
};

fn row(label: &str, scope: u64) -> Record<'_> {
    Record {
        version: 1,
        label,
        phase: "begin",
        scope,
        pid: u32::MAX,
        os_tid: Some(u32::MAX),
        utc_ns: u64::MAX,
        elapsed_ns: u64::MAX,
        capture_elapsed_ns: u64::MAX,
        panicking: true,
    }
}
#[derive(Default)]
struct Sink {
    calls: usize,
    bytes: Vec<u8>,
}
impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.calls += 1;
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
#[test]
fn disabled_scope_never_initializes_a_clock_or_captures_input() {
    let scope = Scope::when_enabled(false, || panic!("disabled capture performed work"));
    assert!(scope.0.is_none());
    drop(scope);
}
#[test]
fn exact_frame_limit_and_utf8_escape_never_emit_a_partial_record() {
    let mut baseline = Sink::default();
    write_record(&mut baseline, &row("", u64::MAX)).unwrap();
    let label = "x".repeat(MAXIMUM_FRAME_BYTES - baseline.bytes.len());
    let mut exact = Sink::default();
    write_record(&mut exact, &row(&label, u64::MAX)).unwrap();
    assert_eq!(exact.calls, 1);
    assert_eq!(exact.bytes.len(), MAXIMUM_FRAME_BYTES);
    let mut refused = Sink::default();
    assert!(write_record(&mut refused, &row(&(label + "x"), u64::MAX)).is_err());
    assert_eq!(refused.calls, 0);
    assert!(refused.bytes.is_empty());
    let mut escaped = Sink::default();
    let label = "界\0\n\"".repeat(64);
    write_record(&mut escaped, &row(&label, 0)).unwrap();
    assert_eq!(escaped.calls, 1);
    let value: serde_json::Value = serde_json::from_slice(&escaped.bytes[PREFIX.len()..]).unwrap();
    assert_eq!(value["label"], label);
}
#[test]
fn short_and_broken_outputs_are_reported_without_retrying_a_fragment() {
    struct Limited {
        calls: usize,
        broken: bool,
    }
    impl Write for Limited {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.calls += 1;
            if self.broken {
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "closed diagnostic",
                ))
            } else {
                Ok(bytes.len() - 1)
            }
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    for broken in [false, true] {
        let mut writer = Limited { calls: 0, broken };
        assert!(write_record(&mut writer, &row("scope", 0)).is_err());
        assert_eq!(writer.calls, 1);
    }
}
#[test]
fn three_competing_pipe_writers_keep_192_frames_complete_among_128_status_lines() {
    let (mut reader, writer) = std::io::pipe().unwrap();
    let receiver = std::thread::spawn(move || {
        let mut bytes = String::new();
        reader.read_to_string(&mut bytes).unwrap();
        bytes
    });
    let barrier = Arc::new(Barrier::new(4));
    let mut senders = Vec::new();
    for producer in 0..3 {
        let mut writer = writer.try_clone().unwrap();
        let barrier = barrier.clone();
        senders.push(std::thread::spawn(move || {
            let label = "界\0".repeat(128);
            barrier.wait();
            for sequence in 0..64 {
                write_record(&mut writer, &row(&label, producer * 64 + sequence)).unwrap();
            }
        }));
    }
    let mut status = writer.try_clone().unwrap();
    senders.push(std::thread::spawn(move || {
        barrier.wait();
        for n in 0..128 {
            status
                .write_all(format!("test status-{n} ... ok\n").as_bytes())
                .unwrap();
        }
    }));
    drop(writer);
    for sender in senders {
        sender.join().unwrap();
    }
    let bytes = receiver.join().unwrap();
    let mut seen = BTreeSet::new();
    let mut statuses = 0;
    for line in bytes.lines() {
        if let Some(json) = line.strip_prefix(std::str::from_utf8(PREFIX).unwrap()) {
            assert!(line.len() < MAXIMUM_FRAME_BYTES);
            let value: serde_json::Value = serde_json::from_str(json).unwrap();
            assert_eq!(value["label"], "界\0".repeat(128));
            assert_eq!(value["utc_ns"].as_u64(), Some(u64::MAX));
            assert!(seen.insert(value["scope"].as_u64().unwrap()));
        } else {
            assert!(line.starts_with("test status-"));
            statuses += 1;
        }
    }
    assert_eq!(seen, (0..192).collect());
    assert_eq!(statuses, 128);
}
