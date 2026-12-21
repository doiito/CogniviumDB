use std::collections::BTreeMap;
use std::io::Read;
use std::path::PathBuf;
use std::time::Duration;

use serde::Serialize;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::model::IoDelta;
use crate::{LiveError, LiveResult};

const MAXIMUM_TASKS: usize = 128;
const BOUNDARY_ATTEMPTS: usize = 4;
const SCHEDULER_SAMPLE_TICKS: u8 = 3;

#[derive(Debug, Serialize)]
pub(crate) struct ProcessMetrics {
    pub(crate) user_cpu_ns: u64,
    pub(crate) system_cpu_ns: u64,
    pub(crate) sched_runtime_ns: u64,
    pub(crate) run_delay_ns: u64,
    pub(crate) timeslices: u64,
    pub(crate) peak_rss_bytes: u64,
    pub(crate) hwm_bytes: u64,
    pub(crate) fd_start: u64,
    pub(crate) fd_peak: u64,
    pub(crate) fd_end: u64,
    pub(crate) threads_start: u64,
    pub(crate) threads_peak: u64,
    pub(crate) threads_end: u64,
    pub(crate) io_delta: IoDelta,
}

#[derive(Debug)]
pub(crate) struct ProcessPair {
    pub(crate) consumer: ProcessMetrics,
    pub(crate) daemon: ProcessMetrics,
}

#[derive(Debug, Clone)]
struct Snapshot {
    user_cpu_ns: u64,
    system_cpu_ns: u64,
    rss_bytes: u64,
    hwm_bytes: u64,
    file_descriptors: u64,
    threads: u64,
    io: IoSnapshot,
}

#[derive(Debug)]
struct BoundarySnapshot {
    process: Snapshot,
    scheduler: SchedulerSnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct TaskIdentity {
    tid: u32,
    starttime_ticks: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SchedulerCounters {
    runtime_ns: u64,
    run_delay_ns: u64,
    timeslices: u64,
}

type SchedulerSnapshot = BTreeMap<TaskIdentity, SchedulerCounters>;

#[derive(Debug)]
struct SchedulerLedger {
    latest: SchedulerSnapshot,
    total: SchedulerCounters,
}

impl SchedulerLedger {
    fn new(latest: SchedulerSnapshot) -> Self {
        Self {
            latest,
            total: SchedulerCounters {
                runtime_ns: 0,
                run_delay_ns: 0,
                timeslices: 0,
            },
        }
    }

    fn observe(&mut self, current: SchedulerSnapshot) -> LiveResult<()> {
        for (identity, end) in &current {
            let observed = match self.latest.get(identity) {
                Some(start) => SchedulerCounters {
                    runtime_ns: delta(end.runtime_ns, start.runtime_ns)?,
                    run_delay_ns: delta(end.run_delay_ns, start.run_delay_ns)?,
                    timeslices: delta(end.timeslices, start.timeslices)?,
                },
                None => *end,
            };
            add_scheduler(&mut self.total, observed)?;
        }
        self.latest = current;
        Ok(())
    }

    fn finish(self) -> SchedulerCounters {
        self.total
    }
}

#[derive(Debug, Clone)]
struct IoSnapshot {
    rchar: u64,
    wchar: u64,
    syscr: u64,
    syscw: u64,
    read_bytes: u64,
    write_bytes: u64,
}

#[derive(Debug)]
struct Peak {
    rss_bytes: u64,
    hwm_bytes: u64,
    file_descriptors: u64,
    threads: u64,
}

impl Peak {
    fn new(snapshot: &Snapshot) -> Self {
        Self {
            rss_bytes: snapshot.rss_bytes,
            hwm_bytes: snapshot.hwm_bytes,
            file_descriptors: snapshot.file_descriptors,
            threads: snapshot.threads,
        }
    }

    fn observe(&mut self, snapshot: &Snapshot) {
        self.rss_bytes = self.rss_bytes.max(snapshot.rss_bytes);
        self.hwm_bytes = self.hwm_bytes.max(snapshot.hwm_bytes);
        self.file_descriptors = self.file_descriptors.max(snapshot.file_descriptors);
        self.threads = self.threads.max(snapshot.threads);
    }
}

pub(crate) struct ProcessSampler {
    stop: oneshot::Sender<()>,
    task: JoinHandle<LiveResult<ProcessPair>>,
}

impl ProcessSampler {
    pub(crate) fn start(daemon_pid: u32) -> LiveResult<Self> {
        let consumer_pid = std::process::id();
        let consumer_start = read_boundary(consumer_pid)?;
        let daemon_start = read_boundary(daemon_pid)?;
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut consumer_peak = Peak::new(&consumer_start.process);
            let mut daemon_peak = Peak::new(&daemon_start.process);
            let mut consumer_scheduler = SchedulerLedger::new(consumer_start.scheduler);
            let mut daemon_scheduler = SchedulerLedger::new(daemon_start.scheduler);
            let mut scheduler_ticks = 0u8;
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {
                        consumer_peak.observe(&read_snapshot(consumer_pid)?);
                        daemon_peak.observe(&read_snapshot(daemon_pid)?);
                        scheduler_ticks = scheduler_ticks.saturating_add(1);
                        if scheduler_ticks >= SCHEDULER_SAMPLE_TICKS {
                            consumer_scheduler.observe(read_scheduler_boundary(consumer_pid)?)?;
                            daemon_scheduler.observe(read_scheduler_boundary(daemon_pid)?)?;
                            scheduler_ticks = 0;
                        }
                    }
                    _ = &mut stopped => break,
                }
            }
            let consumer_end = read_boundary(consumer_pid)?;
            let daemon_end = read_boundary(daemon_pid)?;
            consumer_peak.observe(&consumer_end.process);
            daemon_peak.observe(&daemon_end.process);
            consumer_scheduler.observe(consumer_end.scheduler)?;
            daemon_scheduler.observe(daemon_end.scheduler)?;
            Ok(ProcessPair {
                consumer: metrics(
                    consumer_start.process,
                    consumer_end.process,
                    consumer_peak,
                    consumer_scheduler.finish(),
                )?,
                daemon: metrics(
                    daemon_start.process,
                    daemon_end.process,
                    daemon_peak,
                    daemon_scheduler.finish(),
                )?,
            })
        });
        Ok(Self { stop, task })
    }

    pub(crate) async fn finish(self) -> LiveResult<ProcessPair> {
        self.stop
            .send(())
            .map_err(|_| LiveError::new("process-sampler"))?;
        self.task
            .await
            .map_err(|_| LiveError::new("process-sampler"))?
    }
}

fn metrics(
    start: Snapshot,
    end: Snapshot,
    peak: Peak,
    scheduler: SchedulerCounters,
) -> LiveResult<ProcessMetrics> {
    Ok(ProcessMetrics {
        user_cpu_ns: delta(end.user_cpu_ns, start.user_cpu_ns)?,
        system_cpu_ns: delta(end.system_cpu_ns, start.system_cpu_ns)?,
        sched_runtime_ns: scheduler.runtime_ns,
        run_delay_ns: scheduler.run_delay_ns,
        timeslices: scheduler.timeslices,
        peak_rss_bytes: peak.rss_bytes,
        hwm_bytes: peak.hwm_bytes.max(peak.rss_bytes),
        fd_start: start.file_descriptors,
        fd_peak: peak.file_descriptors,
        fd_end: end.file_descriptors,
        threads_start: start.threads,
        threads_peak: peak.threads,
        threads_end: end.threads,
        io_delta: IoDelta {
            rchar: delta(end.io.rchar, start.io.rchar)?,
            wchar: delta(end.io.wchar, start.io.wchar)?,
            syscr: delta(end.io.syscr, start.io.syscr)?,
            syscw: delta(end.io.syscw, start.io.syscw)?,
            read_bytes: delta(end.io.read_bytes, start.io.read_bytes)?,
            write_bytes: delta(end.io.write_bytes, start.io.write_bytes)?,
        },
    })
}

fn delta(after: u64, before: u64) -> LiveResult<u64> {
    after
        .checked_sub(before)
        .ok_or_else(|| LiveError::new("process-counter"))
}

fn read_boundary(pid: u32) -> LiveResult<BoundarySnapshot> {
    for _ in 0..BOUNDARY_ATTEMPTS {
        let process = match read_snapshot(pid) {
            Ok(process) => process,
            Err(_) => {
                std::thread::yield_now();
                continue;
            }
        };
        let scheduler = match read_scheduler_boundary(pid) {
            Ok(scheduler) => scheduler,
            Err(_) => {
                std::thread::yield_now();
                continue;
            }
        };
        if usize::try_from(process.threads).ok() == Some(scheduler.len()) {
            return Ok(BoundarySnapshot { process, scheduler });
        }
        std::thread::yield_now();
    }
    Err(LiveError::new("process-schedstat"))
}

fn read_scheduler_boundary(pid: u32) -> LiveResult<SchedulerSnapshot> {
    for _ in 0..BOUNDARY_ATTEMPTS {
        let scheduler = match read_scheduler_snapshot(pid) {
            Ok(scheduler) => scheduler,
            Err(_) => {
                std::thread::yield_now();
                continue;
            }
        };
        let root = PathBuf::from(format!("/proc/{pid}"));
        let threads = read(root.join("status"), 64 * 1024)
            .and_then(|value| parse_status(&value).map(|(_, _, threads)| threads));
        if threads
            .ok()
            .and_then(|threads| usize::try_from(threads).ok())
            == Some(scheduler.len())
        {
            return Ok(scheduler);
        }
        std::thread::yield_now();
    }
    Err(LiveError::new("process-schedstat"))
}

fn read_scheduler_snapshot(pid: u32) -> LiveResult<SchedulerSnapshot> {
    let root = PathBuf::from(format!("/proc/{pid}/task"));
    let entries = std::fs::read_dir(&root).map_err(|_| LiveError::new("process-schedstat"))?;
    let mut tids = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|_| LiveError::new("process-schedstat"))?;
        if !entry
            .file_type()
            .map_err(|_| LiveError::new("process-schedstat"))?
            .is_dir()
        {
            return Err(LiveError::new("process-schedstat"));
        }
        let tid = entry
            .file_name()
            .into_string()
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .filter(|value| *value > 0)
            .ok_or_else(|| LiveError::new("process-schedstat"))?;
        tids.push(tid);
        if tids.len() > MAXIMUM_TASKS {
            return Err(LiveError::new("process-schedstat"));
        }
    }
    tids.sort_unstable();
    if tids.is_empty() || tids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(LiveError::new("process-schedstat"));
    }
    let mut snapshot = SchedulerSnapshot::new();
    for tid in tids {
        let task = root.join(tid.to_string());
        let starttime_ticks = parse_task_starttime(&read(task.join("stat"), 64 * 1024)?)?;
        let (runtime_ns, run_delay_ns, timeslices) =
            parse_schedstat(&read(task.join("schedstat"), 4096)?)?;
        let previous = snapshot.insert(
            TaskIdentity {
                tid,
                starttime_ticks,
            },
            SchedulerCounters {
                runtime_ns,
                run_delay_ns,
                timeslices,
            },
        );
        if previous.is_some() {
            return Err(LiveError::new("process-schedstat"));
        }
    }
    Ok(snapshot)
}

fn add_scheduler(total: &mut SchedulerCounters, value: SchedulerCounters) -> LiveResult<()> {
    total.runtime_ns = total
        .runtime_ns
        .checked_add(value.runtime_ns)
        .ok_or_else(|| LiveError::new("process-schedstat"))?;
    total.run_delay_ns = total
        .run_delay_ns
        .checked_add(value.run_delay_ns)
        .ok_or_else(|| LiveError::new("process-schedstat"))?;
    total.timeslices = total
        .timeslices
        .checked_add(value.timeslices)
        .ok_or_else(|| LiveError::new("process-schedstat"))?;
    Ok(())
}

fn read_snapshot(pid: u32) -> LiveResult<Snapshot> {
    let root = PathBuf::from(format!("/proc/{pid}"));
    let (user_cpu_ns, system_cpu_ns) = parse_stat(&read(root.join("stat"), 64 * 1024)?)?;
    let (rss_bytes, hwm_bytes, threads) = parse_status(&read(root.join("status"), 64 * 1024)?)?;
    let io = parse_io(&read(root.join("io"), 16 * 1024)?)?;
    let file_descriptors = std::fs::read_dir(root.join("fd"))
        .map_err(|_| LiveError::new("process-fd"))?
        .try_fold(0_u64, |count, entry| {
            entry.map_err(|_| LiveError::new("process-fd"))?;
            count
                .checked_add(1)
                .ok_or_else(|| LiveError::new("process-fd"))
        })?;
    Ok(Snapshot {
        user_cpu_ns,
        system_cpu_ns,
        rss_bytes,
        hwm_bytes,
        file_descriptors,
        threads,
        io,
    })
}

fn read(path: PathBuf, maximum_bytes: u64) -> LiveResult<String> {
    let metadata = std::fs::metadata(&path).map_err(|_| LiveError::new("process-proc"))?;
    if !metadata.is_file() || metadata.len() > maximum_bytes {
        return Err(LiveError::new("process-proc"));
    }
    let limit = maximum_bytes
        .checked_add(1)
        .ok_or_else(|| LiveError::new("process-proc"))?;
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| LiveError::new("process-proc"))?
        .take(limit)
        .read_to_end(&mut bytes)
        .map_err(|_| LiveError::new("process-proc"))?;
    if u64::try_from(bytes.len()).map_err(|_| LiveError::new("process-proc"))? > maximum_bytes
        || bytes.contains(&0)
    {
        return Err(LiveError::new("process-proc"));
    }
    String::from_utf8(bytes).map_err(|_| LiveError::new("process-proc"))
}

fn parse_stat(value: &str) -> LiveResult<(u64, u64)> {
    let close = value
        .rfind(')')
        .ok_or_else(|| LiveError::new("process-stat"))?;
    let fields = value[close + 1..].split_whitespace().collect::<Vec<_>>();
    let user_ticks = parse_field(&fields, 11, "process-stat")?;
    let system_ticks = parse_field(&fields, 12, "process-stat")?;
    let ticks_per_second = rustix::param::clock_ticks_per_second();
    if ticks_per_second == 0 {
        return Err(LiveError::new("process-stat"));
    }
    Ok((
        ticks_to_ns(user_ticks, ticks_per_second)?,
        ticks_to_ns(system_ticks, ticks_per_second)?,
    ))
}

fn parse_task_starttime(value: &str) -> LiveResult<u64> {
    let close = value
        .rfind(')')
        .ok_or_else(|| LiveError::new("process-schedstat"))?;
    let fields = value[close + 1..].split_whitespace().collect::<Vec<_>>();
    parse_field(&fields, 19, "process-schedstat")
}

fn ticks_to_ns(ticks: u64, ticks_per_second: u64) -> LiveResult<u64> {
    u64::try_from(u128::from(ticks) * 1_000_000_000_u128 / u128::from(ticks_per_second))
        .map_err(|_| LiveError::new("process-stat"))
}

fn parse_schedstat(value: &str) -> LiveResult<(u64, u64, u64)> {
    let fields = value.split_whitespace().collect::<Vec<_>>();
    Ok((
        parse_field(&fields, 0, "process-schedstat")?,
        parse_field(&fields, 1, "process-schedstat")?,
        parse_field(&fields, 2, "process-schedstat")?,
    ))
}

fn parse_status(value: &str) -> LiveResult<(u64, u64, u64)> {
    let fields = value
        .lines()
        .filter_map(|line| line.split_once(':'))
        .map(|(name, raw)| (name, raw.trim()))
        .collect::<BTreeMap<_, _>>();
    Ok((
        kibibytes(&fields, "VmRSS")?,
        kibibytes(&fields, "VmHWM")?,
        fields
            .get("Threads")
            .and_then(|value| value.parse().ok())
            .filter(|value| *value > 0)
            .ok_or_else(|| LiveError::new("process-status"))?,
    ))
}

fn kibibytes(fields: &BTreeMap<&str, &str>, name: &str) -> LiveResult<u64> {
    let mut parts = fields
        .get(name)
        .ok_or_else(|| LiveError::new("process-status"))?
        .split_whitespace();
    let value: u64 = parts
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| LiveError::new("process-status"))?;
    if parts.next() != Some("kB") || parts.next().is_some() {
        return Err(LiveError::new("process-status"));
    }
    value
        .checked_mul(1024)
        .ok_or_else(|| LiveError::new("process-status"))
}

fn parse_io(value: &str) -> LiveResult<IoSnapshot> {
    let fields = value
        .lines()
        .filter_map(|line| line.split_once(':'))
        .filter_map(|(name, raw)| raw.trim().parse::<u64>().ok().map(|value| (name, value)))
        .collect::<BTreeMap<_, _>>();
    Ok(IoSnapshot {
        rchar: required_counter(&fields, "rchar")?,
        wchar: required_counter(&fields, "wchar")?,
        syscr: required_counter(&fields, "syscr")?,
        syscw: required_counter(&fields, "syscw")?,
        read_bytes: required_counter(&fields, "read_bytes")?,
        write_bytes: required_counter(&fields, "write_bytes")?,
    })
}

fn required_counter(fields: &BTreeMap<&str, u64>, name: &str) -> LiveResult<u64> {
    fields
        .get(name)
        .copied()
        .ok_or_else(|| LiveError::new("process-io"))
}

fn parse_field(fields: &[&str], index: usize, class: &'static str) -> LiveResult<u64> {
    fields
        .get(index)
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| LiveError::new(class))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proc_stat_handles_names_with_spaces_and_parentheses() {
        let (user, system) =
            parse_stat("42 (consumer (worker)) R 1 2 3 4 5 6 7 8 9 10 30 70 0 0 0\n").unwrap();
        let ticks = rustix::param::clock_ticks_per_second();
        assert_eq!(user, ticks_to_ns(30, ticks).unwrap());
        assert_eq!(system, ticks_to_ns(70, ticks).unwrap());
        assert_eq!(
            parse_task_starttime(
                "42 (consumer (worker)) R 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 123\n"
            )
            .unwrap(),
            123
        );
    }

    #[test]
    fn proc_status_io_and_schedstat_are_strict_for_required_fields() {
        assert_eq!(parse_schedstat("100 25 9\n").unwrap(), (100, 25, 9));
        assert_eq!(
            parse_status("Name:\ttest\nVmHWM:\t17 kB\nVmRSS:\t13 kB\nThreads:\t4\n").unwrap(),
            (13 * 1024, 17 * 1024, 4)
        );
        let io = parse_io(
            "rchar: 1\nwchar: 2\nsyscr: 3\nsyscw: 4\nread_bytes: 5\nwrite_bytes: 6\ncancelled_write_bytes: 0\n",
        )
        .unwrap();
        assert_eq!(
            (
                io.rchar,
                io.wchar,
                io.syscr,
                io.syscw,
                io.read_bytes,
                io.write_bytes
            ),
            (1, 2, 3, 4, 5, 6)
        );
        assert!(parse_status("VmRSS:\t13 MB\nVmHWM:\t17 kB\nThreads:\t4\n").is_err());
        assert!(parse_io("rchar: invalid\n").is_err());
        assert!(parse_schedstat("100 25\n").is_err());
    }

    #[test]
    fn process_counter_delta_rejects_reset() {
        assert_eq!(delta(8, 3).unwrap(), 5);
        assert!(delta(3, 8).is_err());
    }

    fn task(tid: u32, starttime_ticks: u64) -> TaskIdentity {
        TaskIdentity {
            tid,
            starttime_ticks,
        }
    }

    fn counters(runtime_ns: u64, run_delay_ns: u64, timeslices: u64) -> SchedulerCounters {
        SchedulerCounters {
            runtime_ns,
            run_delay_ns,
            timeslices,
        }
    }

    #[test]
    fn scheduler_ledger_preserves_stable_new_exited_and_reused_threads() {
        let before = SchedulerSnapshot::from([
            (task(10, 100), counters(100, 20, 3)),
            (task(11, 110), counters(200, 30, 4)),
        ]);
        let mut ledger = SchedulerLedger::new(before);
        let after = SchedulerSnapshot::from([
            (task(10, 100), counters(150, 25, 5)),
            (task(11, 110), counters(230, 40, 8)),
            (task(12, 120), counters(7, 2, 1)),
        ]);
        ledger.observe(after).unwrap();
        assert_eq!(ledger.total, counters(87, 17, 7));
        ledger
            .observe(SchedulerSnapshot::from([
                (task(10, 101), counters(1, 0, 1)),
                (task(11, 110), counters(240, 45, 9)),
                (task(12, 120), counters(10, 4, 2)),
            ]))
            .unwrap();
        assert_eq!(ledger.finish(), counters(101, 24, 10));
    }

    #[test]
    fn scheduler_ledger_rejects_reset_and_overflow() {
        let identity = task(10, 100);
        let mut reset =
            SchedulerLedger::new(SchedulerSnapshot::from([(identity, counters(100, 20, 3))]));
        assert!(
            reset
                .observe(SchedulerSnapshot::from([(identity, counters(99, 25, 5),)]))
                .is_err()
        );

        let mut overflow =
            SchedulerLedger::new(SchedulerSnapshot::from([(identity, counters(100, 20, 3))]));
        overflow.total = counters(u64::MAX, 0, 0);
        assert!(
            overflow
                .observe(SchedulerSnapshot::from([(identity, counters(101, 20, 3),)]))
                .is_err()
        );
        assert_eq!(MAXIMUM_TASKS, 128);
        assert_eq!(SCHEDULER_SAMPLE_TICKS, 3);
    }
}
