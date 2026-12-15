use std::{fs::File, io::Read as _};

use cognivium_testkit::benchmark::IoPressureSnapshot;
use serde::{Deserialize, Serialize};

use super::resource_monitor::ResourceSummary;

#[derive(Debug, Clone, Copy, Serialize)]
pub struct PressureSnapshot {
    pub cpu: IoPressureSnapshot,
    pub io: IoPressureSnapshot,
}

impl PressureSnapshot {
    pub fn capture() -> Result<Self, String> {
        let mut text = String::new();
        File::open("/proc/pressure/cpu")
            .and_then(|file| file.take(4097).read_to_string(&mut text))
            .map_err(|_| "CPU pressure is unavailable")?;
        Ok(Self {
            cpu: IoPressureSnapshot::parse(&text).map_err(|_| "CPU pressure is malformed")?,
            io: IoPressureSnapshot::capture().map_err(|_| "I/O pressure is unavailable")?,
        })
    }

    pub fn admissible(self, limit: f64) -> bool {
        [
            self.cpu.some.avg10,
            self.cpu.some.avg60,
            self.io.full.avg10,
            self.io.full.avg60,
        ]
        .into_iter()
        .all(|value| value.is_finite() && value <= limit)
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TransportMetrics {
    pub connections_admitted: u64,
    pub connections_closed: u64,
    pub active_connections: u64,
    pub connections_overloaded: u64,
    pub connections_per_peer_rejected: u64,
    pub connections_unavailable: u64,
    pub handshake_started: u64,
    pub handshake_succeeded: u64,
    pub handshake_failed: u64,
    pub handshake_timed_out: u64,
    pub handshake_overloaded: u64,
    pub accepted_queue_rejected: u64,
    pub identity_rejected: u64,
    pub handshake_cancelled: u64,
    pub active_handshakes: u64,
    pub queued_connections: u64,
    pub metric_contract_failures: u64,
    pub authorization_denied: u64,
    pub authorization_unavailable: u64,
    pub stale_sessions: u64,
    pub configuration_generation: u64,
    pub configuration_available: bool,
}

impl TransportMetrics {
    pub fn from_body(body: &serde_json::Value) -> Result<Self, String> {
        serde_json::from_value(
            body.get("transport")
                .cloned()
                .ok_or("transport metrics are missing")?,
        )
        .map_err(|_| "transport metrics do not match their contract".into())
    }

    pub fn validate_idle(self, expected_active: u64) -> Result<(), String> {
        if self.connections_closed.checked_add(self.active_connections)
            != Some(self.connections_admitted)
            || self.handshake_succeeded != self.handshake_started
            || self.active_connections != expected_active
            || self.active_handshakes != 0
            || self.queued_connections != 0
            || self.configuration_generation != 1
            || !self.configuration_available
            || [
                self.connections_overloaded,
                self.connections_per_peer_rejected,
                self.connections_unavailable,
                self.handshake_failed,
                self.handshake_timed_out,
                self.handshake_overloaded,
                self.accepted_queue_rejected,
                self.identity_rejected,
                self.handshake_cancelled,
                self.metric_contract_failures,
                self.authorization_denied,
                self.authorization_unavailable,
                self.stale_sessions,
            ]
            .into_iter()
            .any(|value| value != 0)
        {
            return Err("transport conservation, freshness or zero-error contract failed".into());
        }
        Ok(())
    }

    pub fn verify_connections(self, after: Self, expected: u64) -> Result<(), String> {
        after.validate_idle(1)?;
        if after.handshake_started.checked_sub(self.handshake_started) != Some(expected)
            || after
                .handshake_succeeded
                .checked_sub(self.handshake_succeeded)
                != Some(expected)
            || after
                .connections_admitted
                .checked_sub(self.connections_admitted)
                != Some(expected)
        {
            return Err("workload did not prove the exact number of fresh mTLS connections".into());
        }
        Ok(())
    }
}

pub fn validate_resources(summary: &ResourceSummary) -> Result<(), String> {
    let baseline = summary.baseline;
    let after = summary.final_sample;
    if after.pid != baseline.pid
        || after.start_ticks != baseline.start_ticks
        || after.file_descriptors != baseline.file_descriptors
        || after.threads > baseline.threads.saturating_add(2)
        || summary.peak_threads > baseline.threads.saturating_add(2)
        || summary.samples < 2
        || summary.peak_rss_bytes > baseline.rss_bytes.saturating_add(32 * 1024 * 1024)
        || summary.peak_high_water_bytes
            > baseline.high_water_bytes.saturating_add(32 * 1024 * 1024)
    {
        return Err("daemon resource identity, descriptor parity or growth gate failed".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metrics() -> TransportMetrics {
        serde_json::from_value(serde_json::json!({
            "connectionsAdmitted":1,"connectionsClosed":0,"activeConnections":1,
            "connectionsOverloaded":0,"connectionsPerPeerRejected":0,"connectionsUnavailable":0,
            "handshakeStarted":1,"handshakeSucceeded":1,"handshakeFailed":0,"handshakeTimedOut":0,
            "handshakeOverloaded":0,"acceptedQueueRejected":0,"identityRejected":0,"handshakeCancelled":0,
            "activeHandshakes":0,"queuedConnections":0,"metricContractFailures":0,
            "authorizationDenied":0,"authorizationUnavailable":0,"staleSessions":0,
            "configurationGeneration":1,"configurationAvailable":true
        })).unwrap()
    }

    #[test]
    fn conservation_rejects_failures_overflow_and_missing_fresh_handshakes() {
        let before = metrics();
        before.validate_idle(1).unwrap();
        assert!(before.verify_connections(before, 1).is_err());
        let mut after = before;
        after.connections_admitted += 4;
        after.connections_closed += 4;
        after.handshake_started += 4;
        after.handshake_succeeded += 4;
        before.verify_connections(after, 4).unwrap();
        after.handshake_failed = 1;
        assert!(after.validate_idle(1).is_err());
        after = before;
        after.connections_closed = u64::MAX;
        assert!(after.validate_idle(1).is_err());
    }

    #[test]
    fn pressure_gate_rejects_cpu_and_io_drift_without_relaxation() {
        let clean = IoPressureSnapshot::parse("some avg10=0.0 avg60=0.0 avg300=0.0 total=1\nfull avg10=0.0 avg60=0.0 avg300=0.0 total=1\n").unwrap();
        let mut snapshot = PressureSnapshot {
            cpu: clean,
            io: clean,
        };
        assert!(snapshot.admissible(5.0));
        snapshot.cpu.some.avg60 = 5.01;
        assert!(!snapshot.admissible(5.0));
        snapshot.cpu = clean;
        snapshot.io.full.avg10 = f64::NAN;
        assert!(!snapshot.admissible(5.0));
    }
}
