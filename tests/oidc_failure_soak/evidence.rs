use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Read as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::oidc_test_support::IdpRequestCounts;
use super::plan::{RuntimePlan, SoakPlan};
use super::resources::{ProcessSnapshot, ProcessSummary};
use super::support::{
    CacheDigest, admit_empty_persistent_root, bounded_bytes, command, ensure_private_tree, hex,
    publish_new, unix_millis,
};

const ZERO_DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000000";
const MAXIMUM_SEGMENT_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Bootstrap,
    Conditional,
    OutageFresh,
    OutageStale,
    FailedClosedHold,
    RestartStale,
    Recovery,
    KeyOverlap,
    KeyRetired,
    Stable,
}

impl Phase {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Bootstrap => "bootstrap",
            Self::Conditional => "conditional",
            Self::OutageFresh => "outage_fresh",
            Self::OutageStale => "outage_stale",
            Self::FailedClosedHold => "failed_closed_hold",
            Self::RestartStale => "restart_stale",
            Self::Recovery => "recovery",
            Self::KeyOverlap => "key_overlap",
            Self::KeyRetired => "key_retired",
            Self::Stable => "stable",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sample {
    pub sequence: u64,
    pub process_segment: u64,
    pub phase: Phase,
    pub monotonic_millis: u64,
    pub wall_unix_millis: u64,
    pub uptime_millis: u64,
    pub authorization_status: u16,
    pub readiness_status: u16,
    pub liveness_status: u16,
    pub authorization_latency_ns: u64,
    pub readiness_latency_ns: u64,
    pub liveness_latency_ns: u64,
    pub idp_requests: IdpRequestCounts,
    pub process: ProcessSnapshot,
    pub cache: Option<CacheDigest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanEnvelope {
    format: String,
    run_id: String,
    created_unix_millis: u64,
    source_revision: String,
    source_tree: String,
    source_dirty: bool,
    architecture: String,
    filesystem: String,
    rustc: String,
    gcc: String,
    plan: SoakPlan,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SegmentBody {
    format: String,
    run_id: String,
    plan_digest: String,
    segment_sequence: u64,
    previous_digest: String,
    samples: Vec<Sample>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SegmentEnvelope {
    body: SegmentBody,
    body_digest: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FinalContext {
    pub passed: bool,
    pub failure: Option<String>,
    pub elapsed_millis: u64,
    pub completed_cycles: u64,
    pub process_summaries: Vec<ProcessSummary>,
}

#[derive(Debug, Serialize)]
struct Distribution {
    count: u64,
    minimum_ns: u64,
    p50_ns: u64,
    p95_ns: u64,
    p99_ns: u64,
    maximum_ns: u64,
}

#[derive(Debug, Serialize)]
struct FinalReport {
    format: &'static str,
    run_id: String,
    plan_digest: String,
    source_revision: String,
    source_tree: String,
    source_dirty: bool,
    architecture: String,
    filesystem: String,
    rustc: String,
    gcc: String,
    passed: bool,
    certified: bool,
    failure: Option<String>,
    elapsed_millis: u64,
    completed_cycles: u64,
    segments: u64,
    samples: u64,
    phase_samples: BTreeMap<String, u64>,
    authorization_latency: Distribution,
    readiness_latency: Distribution,
    liveness_latency: Distribution,
    first_idp_requests: IdpRequestCounts,
    final_idp_requests: IdpRequestCounts,
    process_summaries: Vec<ProcessSummary>,
    final_segment_digest: String,
}

pub struct Evidence {
    root: PathBuf,
    report: PathBuf,
    plan: SoakPlan,
    plan_envelope: PlanEnvelope,
    plan_digest: String,
    buffer: Vec<Sample>,
    next_sample: u64,
    next_segment: u64,
    previous_digest: String,
}

impl Evidence {
    pub fn create(runtime: &RuntimePlan) -> Result<Self, String> {
        let filesystem = admit_empty_persistent_root(&runtime.root, &runtime.report)?;
        for directory in ["segments", "logs", "report"] {
            let path = runtime.root.join(directory);
            fs::create_dir(&path).map_err(|error| format!("create {directory}: {error}"))?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))
                .map_err(|error| format!("protect {directory}: {error}"))?;
        }
        fs::set_permissions(&runtime.root, fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("protect soak root: {error}"))?;
        let plan_envelope = PlanEnvelope {
            format: "cognivium.oidc-wall-clock-soak-envelope.v1".to_owned(),
            run_id: random_run_id()?,
            created_unix_millis: unix_millis()?,
            source_revision: runtime.source_revision.clone(),
            source_tree: runtime.source_tree.clone(),
            source_dirty: runtime.source_dirty,
            architecture: std::env::consts::ARCH.to_owned(),
            filesystem,
            rustc: command("rustc", &["-Vv"])?,
            gcc: command(
                std::env::var("CC").as_deref().unwrap_or("gcc"),
                &["--version"],
            )?
            .lines()
            .next()
            .unwrap_or("")
            .to_owned(),
            plan: runtime.plan.clone(),
        };
        let plan_bytes = json_bytes(&plan_envelope)?;
        let plan_digest = digest(&plan_bytes);
        publish_new(&runtime.root.join("PLAN.json"), &plan_bytes)?;
        Ok(Self {
            root: runtime.root.clone(),
            report: runtime.report.clone(),
            plan: runtime.plan.clone(),
            plan_envelope,
            plan_digest,
            buffer: Vec::with_capacity(runtime.plan.segment_samples),
            next_sample: 0,
            next_segment: 0,
            previous_digest: ZERO_DIGEST.to_owned(),
        })
    }

    pub fn plan(&self) -> &SoakPlan {
        &self.plan
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn append(&mut self, mut sample: Sample) -> Result<(), String> {
        sample.sequence = self.next_sample;
        self.next_sample = self
            .next_sample
            .checked_add(1)
            .ok_or_else(|| "sample sequence overflow".to_owned())?;
        self.buffer.push(sample);
        if self.buffer.len() == self.plan.segment_samples {
            self.flush()?;
        }
        Ok(())
    }

    pub fn checkpoint(&mut self) -> Result<(), String> {
        self.flush()
    }

    pub fn finalize(mut self, context: FinalContext, markers: &[String]) -> Result<(), String> {
        self.flush()?;
        self.verify_plan()?;
        let aggregate = verify_segments(
            &self.root.join("segments"),
            &self.plan_envelope.run_id,
            &self.plan_digest,
        )?;
        if aggregate.samples != self.next_sample || aggregate.segments != self.next_segment {
            return Err("evidence aggregate differs from writer state".to_owned());
        }
        for required in [
            Phase::Bootstrap,
            Phase::Conditional,
            Phase::OutageFresh,
            Phase::OutageStale,
            Phase::FailedClosedHold,
            Phase::RestartStale,
            Phase::Recovery,
            Phase::KeyOverlap,
            Phase::KeyRetired,
            Phase::Stable,
        ] {
            if aggregate
                .phase_samples
                .get(required.name())
                .copied()
                .unwrap_or(0)
                == 0
            {
                return Err(format!(
                    "required OIDC soak phase has no evidence: {}",
                    required.name()
                ));
            }
        }
        let authorization_latency = distribution(&aggregate.authorization_latency)?;
        let readiness_latency = distribution(&aggregate.readiness_latency)?;
        let liveness_latency = distribution(&aggregate.liveness_latency)?;
        if [
            authorization_latency.p99_ns,
            readiness_latency.p99_ns,
            liveness_latency.p99_ns,
        ]
        .into_iter()
        .any(|value| value > 2_000_000_000)
        {
            return Err("OIDC soak probe P99 exceeded two seconds".to_owned());
        }
        let required_millis = self.plan.duration_seconds.saturating_mul(1_000);
        let certified = self.plan.certify
            && context.passed
            && context.failure.is_none()
            && context.elapsed_millis >= required_millis
            && context.completed_cycles > 0;
        let report = FinalReport {
            format: "cognivium.oidc-wall-clock-soak-report.v1",
            run_id: self.plan_envelope.run_id,
            plan_digest: self.plan_digest,
            source_revision: self.plan_envelope.source_revision,
            source_tree: self.plan_envelope.source_tree,
            source_dirty: self.plan_envelope.source_dirty,
            architecture: self.plan_envelope.architecture,
            filesystem: self.plan_envelope.filesystem,
            rustc: self.plan_envelope.rustc,
            gcc: self.plan_envelope.gcc,
            passed: context.passed,
            certified,
            failure: context.failure,
            elapsed_millis: context.elapsed_millis,
            completed_cycles: context.completed_cycles,
            segments: aggregate.segments,
            samples: aggregate.samples,
            phase_samples: aggregate.phase_samples,
            authorization_latency,
            readiness_latency,
            liveness_latency,
            first_idp_requests: aggregate
                .first_idp_requests
                .ok_or_else(|| "evidence has no initial IdP count".to_owned())?,
            final_idp_requests: aggregate
                .final_idp_requests
                .ok_or_else(|| "evidence has no final IdP count".to_owned())?,
            process_summaries: context.process_summaries,
            final_segment_digest: aggregate.final_digest,
        };
        let bytes = json_bytes(&report)?;
        secret_scan(&bytes, markers)?;
        ensure_private_tree(&self.root)?;
        publish_new(&self.report, &bytes)?;
        Ok(())
    }

    fn verify_plan(&self) -> Result<(), String> {
        let bytes = bounded_bytes(&self.root.join("PLAN.json"), MAXIMUM_SEGMENT_BYTES)?;
        if digest(&bytes) != self.plan_digest {
            return Err("OIDC soak plan digest changed after publication".to_owned());
        }
        let plan: PlanEnvelope =
            serde_json::from_slice(&bytes).map_err(|error| format!("decode soak plan: {error}"))?;
        if plan != self.plan_envelope {
            return Err("OIDC soak plan differs from the frozen plan".to_owned());
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), String> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let body = SegmentBody {
            format: "cognivium.oidc-wall-clock-soak-segment.v1".to_owned(),
            run_id: self.plan_envelope.run_id.clone(),
            plan_digest: self.plan_digest.clone(),
            segment_sequence: self.next_segment,
            previous_digest: self.previous_digest.clone(),
            samples: std::mem::take(&mut self.buffer),
        };
        let body_bytes = serde_json::to_vec(&body).map_err(|error| error.to_string())?;
        let body_digest = digest(&body_bytes);
        let envelope = SegmentEnvelope {
            body,
            body_digest: body_digest.clone(),
        };
        let bytes = json_bytes(&envelope)?;
        if u64::try_from(bytes.len()).map_err(|error| error.to_string())? > MAXIMUM_SEGMENT_BYTES {
            return Err("evidence segment exceeds maximum bytes".to_owned());
        }
        let path = self
            .root
            .join("segments")
            .join(format!("{:020}.json", self.next_segment));
        publish_new(&path, &bytes)?;
        self.previous_digest = body_digest;
        self.next_segment = self
            .next_segment
            .checked_add(1)
            .ok_or_else(|| "segment sequence overflow".to_owned())?;
        self.buffer = Vec::with_capacity(self.plan.segment_samples);
        Ok(())
    }
}

#[derive(Debug)]
struct Aggregate {
    segments: u64,
    samples: u64,
    phase_samples: BTreeMap<String, u64>,
    authorization_latency: Vec<u64>,
    readiness_latency: Vec<u64>,
    liveness_latency: Vec<u64>,
    first_idp_requests: Option<IdpRequestCounts>,
    final_idp_requests: Option<IdpRequestCounts>,
    final_digest: String,
}

fn verify_segments(directory: &Path, run_id: &str, plan_digest: &str) -> Result<Aggregate, String> {
    let mut paths = fs::read_dir(directory)
        .map_err(|error| format!("read evidence segments: {error}"))?
        .map(|entry| {
            entry
                .map(|entry| entry.path())
                .map_err(|error| error.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    let mut aggregate = Aggregate {
        segments: 0,
        samples: 0,
        phase_samples: BTreeMap::new(),
        authorization_latency: Vec::new(),
        readiness_latency: Vec::new(),
        liveness_latency: Vec::new(),
        first_idp_requests: None,
        final_idp_requests: None,
        final_digest: ZERO_DIGEST.to_owned(),
    };
    for (ordinal, path) in paths.iter().enumerate() {
        let expected_name = format!("{ordinal:020}.json");
        if path.file_name().and_then(|name| name.to_str()) != Some(expected_name.as_str()) {
            return Err("evidence segment namespace is noncanonical".to_owned());
        }
        let bytes = bounded_bytes(path, MAXIMUM_SEGMENT_BYTES)?;
        let envelope: SegmentEnvelope =
            serde_json::from_slice(&bytes).map_err(|error| format!("decode segment: {error}"))?;
        let body_bytes = serde_json::to_vec(&envelope.body).map_err(|error| error.to_string())?;
        if envelope.body_digest != digest(&body_bytes)
            || envelope.body.run_id != run_id
            || envelope.body.plan_digest != plan_digest
            || envelope.body.segment_sequence != ordinal as u64
            || envelope.body.previous_digest != aggregate.final_digest
            || envelope.body.format != "cognivium.oidc-wall-clock-soak-segment.v1"
            || envelope.body.samples.is_empty()
            || envelope.body.samples.len() > 60
        {
            return Err("evidence segment identity or digest is invalid".to_owned());
        }
        for sample in &envelope.body.samples {
            if sample.sequence != aggregate.samples {
                return Err("evidence sample sequence is invalid".to_owned());
            }
            aggregate.samples = aggregate
                .samples
                .checked_add(1)
                .ok_or_else(|| "evidence sample count overflow".to_owned())?;
            *aggregate
                .phase_samples
                .entry(sample.phase.name().to_owned())
                .or_insert(0) += 1;
            aggregate
                .authorization_latency
                .push(sample.authorization_latency_ns);
            aggregate
                .readiness_latency
                .push(sample.readiness_latency_ns);
            aggregate.liveness_latency.push(sample.liveness_latency_ns);
            aggregate
                .first_idp_requests
                .get_or_insert(sample.idp_requests);
            aggregate.final_idp_requests = Some(sample.idp_requests);
        }
        aggregate.segments = aggregate.segments.saturating_add(1);
        aggregate.final_digest = envelope.body_digest;
    }
    if aggregate.samples == 0 {
        return Err("evidence contains no samples".to_owned());
    }
    Ok(aggregate)
}

fn distribution(values: &[u64]) -> Result<Distribution, String> {
    if values.is_empty() {
        return Err("latency distribution is empty".to_owned());
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let at = |percent: usize| sorted[(sorted.len() * percent).div_ceil(100) - 1];
    Ok(Distribution {
        count: u64::try_from(sorted.len()).map_err(|error| error.to_string())?,
        minimum_ns: sorted[0],
        p50_ns: at(50),
        p95_ns: at(95),
        p99_ns: at(99),
        maximum_ns: *sorted.last().expect("nonempty latency distribution"),
    })
}

fn random_run_id() -> Result<String, String> {
    let mut bytes = [0_u8; 16];
    File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|error| format!("read operating-system random source: {error}"))?;
    Ok(hex(&bytes))
}

fn json_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    let mut bytes = serde_json::to_vec_pretty(value).map_err(|error| error.to_string())?;
    bytes.push(b'\n');
    Ok(bytes)
}

fn digest(bytes: &[u8]) -> String {
    hex(blake3::hash(bytes).as_bytes())
}

fn secret_scan(bytes: &[u8], markers: &[String]) -> Result<(), String> {
    let text = std::str::from_utf8(bytes).map_err(|_| "final report is not UTF-8".to_owned())?;
    if text.contains("eyJhbGci") || text.contains("Authorization:") || text.contains("Bearer ") {
        return Err("final report contains a credential-shaped value".to_owned());
    }
    for marker in markers.iter().filter(|marker| !marker.is_empty()) {
        if text.contains(marker) {
            return Err("final report contains a private marker".to_owned());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Sample {
        Sample {
            sequence: 0,
            process_segment: 0,
            phase: Phase::Bootstrap,
            monotonic_millis: 1,
            wall_unix_millis: 2,
            uptime_millis: 3,
            authorization_status: 200,
            readiness_status: 200,
            liveness_status: 200,
            authorization_latency_ns: 4,
            readiness_latency_ns: 5,
            liveness_latency_ns: 6,
            idp_requests: IdpRequestCounts {
                discovery: 1,
                jwks: 1,
                unavailable: 0,
            },
            process: ProcessSnapshot {
                pid: 7,
                start_ticks: 8,
                rss_bytes: 9,
                high_water_bytes: 10,
                file_descriptors: 11,
                threads: 12,
                cpu_ticks: 13,
                read_bytes: 14,
                write_bytes: 15,
            },
            cache: None,
        }
    }

    #[test]
    fn distribution_uses_nearest_rank() {
        let value = distribution(&[4, 1, 3, 2]).unwrap();
        assert_eq!(value.minimum_ns, 1);
        assert_eq!(value.p50_ns, 2);
        assert_eq!(value.p95_ns, 4);
        assert_eq!(value.p99_ns, 4);
        assert_eq!(value.maximum_ns, 4);
    }

    #[test]
    fn secret_scan_rejects_tokens_and_explicit_markers() {
        assert!(secret_scan(b"{\"token\":\"eyJhbGci\"}", &[]).is_err());
        assert!(secret_scan(b"safe forbidden safe", &["forbidden".to_owned()]).is_err());
        assert!(secret_scan(b"safe", &["forbidden".to_owned()]).is_ok());
    }

    #[test]
    fn segment_verifier_rejects_digest_damage_and_unknown_fields() {
        let root = tempfile::tempdir().unwrap();
        let body = SegmentBody {
            format: "cognivium.oidc-wall-clock-soak-segment.v1".to_owned(),
            run_id: "run".to_owned(),
            plan_digest: "plan".to_owned(),
            segment_sequence: 0,
            previous_digest: ZERO_DIGEST.to_owned(),
            samples: vec![sample()],
        };
        let body_digest = digest(&serde_json::to_vec(&body).unwrap());
        let mut envelope = serde_json::to_value(SegmentEnvelope { body, body_digest }).unwrap();
        envelope
            .as_object_mut()
            .unwrap()
            .insert("unknown".to_owned(), serde_json::Value::Bool(true));
        fs::write(
            root.path().join("00000000000000000000.json"),
            serde_json::to_vec(&envelope).unwrap(),
        )
        .unwrap();
        assert!(verify_segments(root.path(), "run", "plan").is_err());

        envelope.as_object_mut().unwrap().remove("unknown");
        envelope["body_digest"] = serde_json::Value::String(ZERO_DIGEST.to_owned());
        fs::write(
            root.path().join("00000000000000000000.json"),
            serde_json::to_vec(&envelope).unwrap(),
        )
        .unwrap();
        assert!(verify_segments(root.path(), "run", "plan").is_err());
    }
}
