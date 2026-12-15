//! Opt-in bounded native observations; no replacement endpoint or I/O policy.
use super::native_task_wait;
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

const RECENT: usize = 24;
const LONGEST: usize = 8;
const TEXT_BYTES: usize = 4096;

#[derive(Debug, serde::Serialize)]
pub(in crate::engine) struct Report {
    samples: u64,
    recent: VecDeque<Sample>,
    longest_observed_runs: Vec<ObservedRun>,
    error: Option<String>,
}
#[derive(Debug, serde::Serialize)]
struct Sample {
    at_us: u128,
    native: String,
}
#[derive(Debug, serde::Serialize)]
struct ObservedRun {
    start_us: u128,
    observed_us: u128,
    native: String,
}

pub(in crate::engine) struct Sampler {
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<Report>>,
    label: &'static str,
}
impl Sampler {
    pub(in crate::engine) fn start(
        enabled: bool,
        label: &'static str,
        thread_name: &'static str,
    ) -> Option<Self> {
        if !enabled {
            return None;
        }
        let task = match std::fs::read_link("/proc/thread-self") {
            Ok(task) => task,
            Err(error) => {
                eprintln!("{label} native sampler unavailable: {error}");
                return None;
            }
        };
        let stop = Arc::new(AtomicBool::new(false));
        let finished = stop.clone();
        match std::thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                let began = Instant::now();
                let mut report = Report {
                    samples: 0,
                    recent: VecDeque::with_capacity(RECENT),
                    longest_observed_runs: Vec::with_capacity(LONGEST + 1),
                    error: None,
                };
                let mut previous = None::<(Instant, String)>;
                while !finished.load(Ordering::Acquire) {
                    let now = Instant::now();
                    let mut native = native_task_wait(&task);
                    if native.len() > TEXT_BYTES {
                        let mut end = TEXT_BYTES;
                        while !native.is_char_boundary(end) {
                            end -= 1;
                        }
                        native.truncate(end);
                    }
                    report.samples = report.samples.saturating_add(1);
                    if report.recent.len() == RECENT {
                        report.recent.pop_front();
                    }
                    report.recent.push_back(Sample {
                        at_us: began.elapsed().as_micros(),
                        native: native.clone(),
                    });
                    match previous.take() {
                        Some((start, old)) if old == native => previous = Some((start, old)),
                        Some((start, old)) => {
                            retain_run(&mut report, began, start, now, old);
                            previous = Some((now, native));
                        }
                        None => previous = Some((now, native)),
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
                if let Some((start, native)) = previous {
                    retain_run(&mut report, began, start, Instant::now(), native);
                }
                report
            }) {
            Ok(worker) => Some(Self {
                stop,
                worker: Some(worker),
                label,
            }),
            Err(error) => {
                eprintln!("{label} native sampler thread unavailable: {error}");
                None
            }
        }
    }

    pub(in crate::engine) fn finish(mut self) -> Report {
        self.stop.store(true, Ordering::Release);
        match self.worker.take().expect("native sampler worker").join() {
            Ok(report) => report,
            Err(_) => Report {
                samples: 0,
                recent: VecDeque::new(),
                longest_observed_runs: Vec::new(),
                error: Some("native observer unwound; original assertions remain required".into()),
            },
        }
    }
}
impl Drop for Sampler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            use std::io::Write;
            let label = self.label;
            let _ = writeln!(
                std::io::stderr().lock(),
                "{label} native observer during original unwind: {:?}",
                worker.join()
            );
        }
    }
}

fn retain_run(report: &mut Report, began: Instant, start: Instant, end: Instant, native: String) {
    report.longest_observed_runs.push(ObservedRun {
        start_us: start.duration_since(began).as_micros(),
        observed_us: end.duration_since(start).as_micros(),
        native,
    });
    report
        .longest_observed_runs
        .sort_unstable_by_key(|run| std::cmp::Reverse(run.observed_us));
    report.longest_observed_runs.truncate(LONGEST);
}
