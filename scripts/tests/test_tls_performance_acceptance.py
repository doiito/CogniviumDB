import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import tls_performance_acceptance as acceptance


def fixture(formal=False):
    pairs, shapes = (30, [128, 512, 128]) if formal else (1, [4, 4, 4])
    line = {"avg10": 0.0, "avg60": 0.0, "avg300": 0.0, "total_micros": 1}
    pressure = {kind: {scope: dict(line) for scope in ["some", "full"]} for kind in ["cpu", "io"]}
    arms, summaries, observations = [], [], []
    for case, count in zip(acceptance.CASES, shapes):
        values = {name: [] for name in ["oldWall", "newWall", "oldCpu", "newCpu", "oldRequests", "newRequests"]}
        for pair in range(pairs):
            for candidate in ([False, True] if pair % 2 == 0 else [True, False]):
                reuse = case == "reused_authorized_request" or (case == "reuse_vs_reconnect" and candidate)
                connections = 1 if reuse else count
                latency = 400 if case == "reuse_vs_reconnect" and candidate else 1000
                process = {"pid": len(arms) + 100, "start_ticks": len(arms) + 10,
                           "rss_bytes": 1024, "high_water_bytes": 2048, "file_descriptors": 10,
                           "threads": 2, "cpu_ticks": 7, "read_bytes": 0, "write_bytes": 0}
                before = dict.fromkeys(acceptance.ZERO, 0)
                before.update(connectionsAdmitted=1, connectionsClosed=0, activeConnections=1,
                              handshakeStarted=1, handshakeSucceeded=1,
                              configurationGeneration=1, configurationAvailable=True)
                after = dict(before)
                for name in ["connectionsAdmitted", "connectionsClosed", "handshakeStarted", "handshakeSucceeded"]:
                    after[name] += connections
                arm = {"scenario": case, "pair": pair, "candidate": candidate,
                       "freshCrl": case == "reuse_vs_reconnect" or candidate,
                       "reuse": reuse, "operations": count, "wallNs": latency * count,
                       "requestLatenciesNs": [latency] * count,
                       "cpu": {"execution_ns": 1000 * count, "run_delay_ns": 0, "timeslices": 1},
                       "socketCount": connections, "socketPortDigest": "c" * 64, "cpuAffinity": "0-1",
                       "pressureBefore": copy.deepcopy(pressure), "pressureAfter": copy.deepcopy(pressure),
                       "resources": {"baseline": dict(process), "finalSample": dict(process), "samples": 2,
                                     "peakRssBytes": 1024, "peakHighWaterBytes": 2048,
                                     "peakFileDescriptors": 11, "peakThreads": 2},
                       "transportBefore": before, "transportAfter": after}
                arms.append(arm)
                for phase in ["before", "after"]:
                    observations.append({"scenario": case, "pair": pair, "candidate": candidate,
                                         "phase": phase, "observed": copy.deepcopy(pressure)})
                prefix = "new" if candidate else "old"
                values[prefix + "Wall"].append(latency)
                values[prefix + "Cpu"].append(1000)
                values[prefix + "Requests"].extend([latency] * count)
        summary = {"scenario": case, "pairs": pairs, "numericPassed": True}
        for key, name in [("referenceWall", "oldWall"), ("candidateWall", "newWall"),
                          ("referenceCpu", "oldCpu"), ("candidateCpu", "newCpu"),
                          ("referenceRequestLatency", "oldRequests"), ("candidateRequestLatency", "newRequests")]:
            summary[key] = acceptance.distribution(values[name])
        summary.update(wallChangeCi95=acceptance.interval(values["oldWall"], values["newWall"]),
                       cpuChangeCi95=acceptance.interval(values["oldCpu"], values["newCpu"]),
                       wallP95Ratio=(0.4 if case == "reuse_vs_reconnect" else 1.0), cpuP95Ratio=1.0)
        summaries.append(summary)
    return {"format": "cognivium.inbound-tls-performance-report.v1", "passed": True, "certified": formal,
            "admissible": True, "failure": None, "sourceCommit": "a" * 40, "sourceTree": "b" * 40,
            "sourceDirty": False, "architecture": "x86_64", "filesystem": "ext2/ext3",
            "daemonBinaryBlake3": "d" * 64, "testBinaryBlake3": "e" * 64,
            "compiler": "rustc 1.98.1 (fixture)", "kernel": "Linux fixture", "cpuAffinity": "0-1",
            "sessionResumption": False, "tcpNodelay": True, "clientExecutor": "current_thread",
            "plan": {"certify": formal, "pairs": pairs, "handshakeRequests": shapes[0], "reusedRequests": shapes[1],
                     "reconnectRequests": shapes[2], "warmupRequests": 16, "armDeadlineSeconds": 120,
                     "totalDeadlineSeconds": 1800, "sampleIntervalMillis": 10, "maximumPressurePercent": 5.0},
            "outcome": {"pressureBefore": copy.deepcopy(pressure), "pressureAfter": copy.deepcopy(pressure),
                        "currentArm": None, "pressureObservations": observations, "arms": arms, "summaries": summaries}}


class TlsPerformanceAcceptanceTests(unittest.TestCase):
    def test_smoke_is_not_certification_and_complete_formal_shape_passes(self):
        self.assertEqual(acceptance.validate(fixture()), {"pairs": 1, "arms": 6, "certified": False})
        self.assertEqual(acceptance.validate(fixture(True)), {"pairs": 30, "arms": 180, "certified": True})
        with self.assertRaises(ValueError):
            acceptance.validate(fixture(), certify=True)

    def test_order_counts_security_and_program_binding_cannot_be_forged(self):
        for field, value in [("pair", True), ("candidate", True), ("operations", 1),
                             ("freshCrl", True), ("reuse", True), ("socketCount", 1),
                             ("socketPortDigest", "bad"), ("cpuAffinity", "2-3"), ("surplus", 1)]:
            report = fixture()
            report["outcome"]["arms"][0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                acceptance.validate(report)
        with self.assertRaises(ValueError):
            acceptance.validate(fixture(), expected_commit="f" * 40)

    def test_missing_failed_duplicate_and_reduced_evidence_is_rejected(self):
        for change in [lambda r: r["outcome"]["arms"].pop(),
                       lambda r: r["outcome"]["arms"].append(r["outcome"]["arms"][0]),
                       lambda r: r.update(passed=False), lambda r: r.update(certified=True),
                       lambda r: r["outcome"].update(currentArm=["handshake_one_request", 0, True]),
                       lambda r: r["outcome"]["pressureObservations"].pop(),
                       lambda r: r["plan"].update(maximumPressurePercent=6.0),
                       lambda r: r.update(sessionResumption=True)]:
            report = fixture()
            change(report)
            with self.assertRaises(ValueError):
                acceptance.validate(report)

    def test_metrics_resources_and_timing_claims_are_recomputed(self):
        for change in [lambda a: a["transportAfter"].update(handshakeSucceeded=1),
                       lambda a: a["transportAfter"].update(metricContractFailures=1),
                       lambda a: a["resources"]["finalSample"].update(file_descriptors=11),
                       lambda a: a["resources"]["finalSample"].update(start_ticks=99),
                       lambda a: a["resources"].update(peakThreads=5),
                       lambda a: a["resources"].update(peakRssBytes=33 * 1024**2),
                       lambda a: a["requestLatenciesNs"].pop(),
                       lambda a: a["requestLatenciesNs"].__setitem__(0, 100_000),
                       lambda a: a["pressureBefore"]["cpu"]["some"].update(avg10=5.1)]:
            report = fixture()
            change(report["outcome"]["arms"][0])
            with self.assertRaises(ValueError):
                acceptance.validate(report)
        for change in [lambda s: s.update(wallP95Ratio=0.01),
                       lambda s: s["wallChangeCi95"].update(upper=-0.9),
                       lambda s: s["candidateRequestLatency"].update(p95_ns=1)]:
            report = fixture()
            change(report["outcome"]["summaries"][0])
            with self.assertRaises(ValueError):
                acceptance.validate(report)

    def test_duplicate_json_and_nonfinite_numbers_are_not_loaded(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "report.json"
            for raw in ['{"passed":true,"passed":false}', '{"value":NaN}']:
                path.write_text(raw)
                with self.assertRaises(ValueError):
                    acceptance.load(path)
            path.write_text(json.dumps(fixture()))
            self.assertFalse(acceptance.validate(acceptance.load(path))["certified"])


if __name__ == "__main__":
    unittest.main()
