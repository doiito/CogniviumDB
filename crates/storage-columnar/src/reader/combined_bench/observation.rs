use super::*;

fn cpu() -> u64 {
    // schedstat otherwise lags until the next scheduler accounting event.
    std::thread::yield_now();
    std::fs::read_to_string("/proc/thread-self/schedstat")
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}
fn io() -> [u64; 2] {
    let data = std::fs::read_to_string("/proc/thread-self/io").unwrap();
    let field = |name: &str| {
        data.lines()
            .find_map(|l| l.strip_prefix(name))
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap()
    };
    [field("syscr:"), field("read_bytes:")]
}
pub(super) fn validate_cpu() {
    let before = cpu();
    let start = Instant::now();
    while start.elapsed().as_micros() < 200 {
        black_box(864);
    }
    let wall_ns = start.elapsed().as_nanos();
    let cpu_ns = cpu() - before;
    assert!(cpu_ns > 0, "short thread CPU interval must be observable");
    println!(
        "COMBINED_CPU_PROBE {}",
        json!({"wall_ns":wall_ns,"cpu_ns":cpu_ns,"yield_before_schedstat":true})
    );
}
pub(super) fn assert_cpu15() {
    let data = std::fs::read_to_string("/proc/thread-self/status").unwrap();
    assert_eq!(
        data.lines()
            .find_map(|l| l.strip_prefix("Cpus_allowed_list:"))
            .unwrap()
            .trim(),
        "15"
    );
}
pub(super) fn measure<T>(
    source: &ProbeSource,
    parent: &SharedMemoryBudget,
    operations: usize,
    run: impl FnOnce() -> T,
) -> (T, Value) {
    let before_io = io();
    let before_cpu = cpu();
    let before = source.snapshot();
    let start = Instant::now();
    let result = run();
    let wall = start.elapsed().as_nanos() as u64;
    let after = source.snapshot();
    let after_cpu = cpu();
    let after_io = io();
    (
        result,
        json!({"operations":operations,"wall_ns":wall,"cpu_ns":after_cpu-before_cpu,
        "source_calls":after[0]-before[0],"source_bytes":after[1]-before[1],
        "resident_probes":after[2]-before[2],"resident_probe_bytes":after[3]-before[3],
        "kernel_read_calls_including_probes":after_io[0]-before_io[0],"physical_read_bytes":after_io[1]-before_io[1],
        "parent":parent.usage(),"probe_syscalls_included":true}),
    )
}
