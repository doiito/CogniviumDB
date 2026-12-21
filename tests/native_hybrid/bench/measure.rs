use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, path::Path};

fn counter(data: &str, name: &str) -> u64 {
    data.lines()
        .find_map(|l| l.strip_prefix(name))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[derive(Clone, Copy, Default, serde::Serialize)]
pub(super) struct Io {
    pub read_bytes: u64,
    pub write_bytes: u64,
    pub rchar: u64,
    pub wchar: u64,
}

impl Io {
    pub fn add(&mut self, io: Self) {
        self.read_bytes += io.read_bytes;
        self.write_bytes += io.write_bytes;
        self.rchar += io.rchar;
        self.wchar += io.wchar;
    }
    pub fn now() -> Self {
        let data = fs::read_to_string("/proc/self/io").unwrap();
        Self {
            read_bytes: counter(&data, "read_bytes:"),
            write_bytes: counter(&data, "write_bytes:"),
            rchar: counter(&data, "rchar:"),
            wchar: counter(&data, "wchar:"),
        }
    }
    pub fn since(self, old: Self) -> Self {
        Self {
            read_bytes: self.read_bytes - old.read_bytes,
            write_bytes: self.write_bytes - old.write_bytes,
            rchar: self.rchar - old.rchar,
            wchar: self.wchar - old.wchar,
        }
    }
}

pub(super) fn peak_rss_kib() -> u64 {
    counter(&fs::read_to_string("/proc/self/status").unwrap(), "VmHWM:")
}

pub(crate) fn directory_bytes(p: &Path) -> u64 {
    let mut size = 0;
    for entry in fs::read_dir(p).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        assert!(kind.is_file() || kind.is_dir());
        size += if kind.is_dir() {
            directory_bytes(&entry.path())
        } else {
            entry.metadata().unwrap().len()
        };
    }
    size
}

#[derive(Clone, Debug, serde::Serialize)]
pub(super) struct Quality {
    pub ranks: Vec<usize>,
    relevant: usize,
    recall: f64,
    reciprocal: f64,
    ndcg: f64,
}

pub(super) fn quality(ids: &[&str], labels: &[String], k: usize) -> Quality {
    assert!(k > 0 && !labels.is_empty() && ids.len() <= k);
    assert_eq!(labels.iter().collect::<BTreeSet<_>>().len(), labels.len());
    assert_eq!(
        ids.iter().collect::<BTreeSet<_>>().len(),
        ids.len(),
        "duplicate result ID"
    );
    let ranks = ids
        .iter()
        .enumerate()
        .filter(|(_, id)| labels.iter().any(|key| key == *id))
        .map(|(i, _)| i + 1)
        .collect::<Vec<_>>();
    let discount = |r: usize| 1. / ((r + 1) as f64).log2();
    Quality {
        relevant: labels.len(),
        recall: ranks.len() as f64 / labels.len() as f64,
        reciprocal: ranks.first().map_or(0., |r| 1. / *r as f64),
        ndcg: ranks.iter().copied().map(discount).sum::<f64>()
            / (1..=k.min(labels.len())).map(discount).sum::<f64>(),
        ranks,
    }
}

#[derive(serde::Serialize)]
pub(super) struct Sample {
    pub category: &'static str,
    pub ordered_ids: String,
    pub quality: Quality,
    pub us: u64,
    pub work: usize,
    pub logical_bytes: u64,
    pub io: Io,
    pub channel_us: std::collections::BTreeMap<String, u64>,
}

fn percentile(sorted: &[u64], per_mille: usize) -> u64 {
    sorted[(sorted.len() * per_mille).div_ceil(1000) - 1]
}

pub(super) fn summarize(samples: &[Sample]) -> Value {
    let n = samples.len();
    assert!(n > 0);
    let mut times = samples.iter().map(|s| s.us).collect::<Vec<_>>();
    times.sort_unstable();
    json!({
        "n":n,"recall":samples.iter().map(|s|s.quality.recall).sum::<f64>()/n as f64,
        "mrr":samples.iter().map(|s|s.quality.reciprocal).sum::<f64>()/n as f64,
        "ndcg":samples.iter().map(|s|s.quality.ndcg).sum::<f64>()/n as f64,
        "top1":samples.iter().filter(|s|s.quality.ranks.first()==Some(&1)).count(),
        "p50_us":percentile(&times,500),"p95_us":percentile(&times,950),
        "p99_us":(n>=100).then(||percentile(&times,990)),
        "p999_us":(n>=1000).then(||percentile(&times,999)),
        "max_us":times.last(),"work":samples.iter().map(|s|s.work as u64).sum::<u64>(),
        "logical_bytes":samples.iter().map(|s|s.logical_bytes).sum::<u64>(),
        "read_bytes":samples.iter().map(|s|s.io.read_bytes).sum::<u64>(),
        "write_bytes":samples.iter().map(|s|s.io.write_bytes).sum::<u64>(),
        "rchar":samples.iter().map(|s|s.io.rchar).sum::<u64>(),
        "wchar":samples.iter().map(|s|s.io.wchar).sum::<u64>(),
    })
}
#[test]
fn metrics_account_for_multiple_answers_missing_hits_and_ties() {
    let labels = ["one".to_string(), "two".to_string()];
    let q = quality(&["bad", "one"], &labels, 3);
    assert_eq!((q.recall, q.reciprocal), (0.5, 0.5));
    assert!((q.ndcg - 0.38685280723454163).abs() < 1e-12);
    let cutoff = quality(&["two"], &labels, 1);
    assert_eq!((cutoff.recall, cutoff.ndcg), (0.5, 1.));
    let miss = quality(&[], &labels, 3);
    assert_eq!((miss.recall, miss.reciprocal, miss.ndcg), (0., 0., 0.));
    let samples: Vec<_> = (1..=1000)
        .map(|us| Sample {
            category: "test",
            ordered_ids: String::new(),
            quality: q.clone(),
            us,
            work: 1,
            logical_bytes: 4,
            io: Io::default(),
            channel_us: Default::default(),
        })
        .collect();
    let one = summarize(&samples[..1]);
    assert!(one["p99_us"].is_null() && one["p999_us"].is_null());
    let many = summarize(&samples);
    assert_eq!(many["p50_us"], 500);
    assert_eq!(many["p95_us"], 950);
    assert_eq!(many["p99_us"], 990);
    assert_eq!(many["p999_us"], 999);
    assert_eq!(many["logical_bytes"], 4000);
}

#[test]
#[should_panic(expected = "duplicate result ID")]
fn repeated_id_is_not_relevance() {
    quality(&["A", "A"], &["A".into()], 2);
}
