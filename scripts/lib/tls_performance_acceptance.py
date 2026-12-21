"""Bounded offline validation of TLS paired performance and conservation evidence."""
import argparse
import json
import math
from pathlib import Path
import re

import cargo_artifact
from paired_statistics import distribution, interval

CASES = ["handshake_one_request", "reused_authorized_request", "reuse_vs_reconnect"]
ZERO = ["connectionsOverloaded", "connectionsPerPeerRejected", "connectionsUnavailable",
        "handshakeFailed", "handshakeTimedOut", "handshakeOverloaded", "acceptedQueueRejected",
        "identityRejected", "handshakeCancelled", "activeHandshakes", "queuedConnections",
        "metricContractFailures", "authorizationDenied", "authorizationUnavailable", "staleSessions"]


def fields(value, names):
    require(isinstance(value, dict) and set(value) == set(names.split()), "closed evidence fields differ")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def uint(value, positive=False):
    require(type(value) is int and (1 if positive else 0) <= value < 2**64, "invalid unsigned evidence value")
    return value


def pressure(value):
    require(isinstance(value, dict) and set(value) == {"cpu", "io"}, "pressure sample missing")
    for kind in ["cpu", "io"]:
        require(set(value[kind]) == {"some", "full"}, "pressure class missing")
        for line in value[kind].values():
            require(set(line) == {"avg10", "avg60", "avg300", "total_micros"}, "pressure fields differ")
            uint(line["total_micros"])
            for name in ["avg10", "avg60", "avg300"]:
                number = line[name]
                require(type(number) in (float, int) and math.isfinite(number) and 0 <= number <= 100,
                        "invalid pressure percentage")
    return max(value["cpu"]["some"]["avg10"], value["cpu"]["some"]["avg60"],
               value["io"]["full"]["avg10"], value["io"]["full"]["avg60"]) <= 5.0


def resources(value, identities):
    fields(value, "baseline finalSample samples peakRssBytes peakHighWaterBytes peakFileDescriptors peakThreads")
    before, after = value["baseline"], value["finalSample"]
    names = {"pid", "start_ticks", "rss_bytes", "high_water_bytes", "file_descriptors",
              "threads", "cpu_ticks", "read_bytes", "write_bytes"}
    require(set(before) == names and set(after) == names, "process resource fields differ")
    for sample in [before, after]:
        for name, counter in sample.items():
            uint(counter, name in {"pid", "start_ticks", "rss_bytes", "high_water_bytes", "file_descriptors", "threads"})
        require(sample["high_water_bytes"] >= sample["rss_bytes"], "RSS exceeds its high-water mark")
    identity = (before["pid"], before["start_ticks"])
    require(identity not in identities and identity == (after["pid"], after["start_ticks"]), "daemon identity reused or changed")
    identities.add(identity)
    require(before["file_descriptors"] == after["file_descriptors"], "daemon FD did not return to baseline")
    for name in ["cpu_ticks", "read_bytes", "write_bytes"]:
        require(after[name] >= before[name], "process monotonic counter regressed")
    require(uint(value["samples"], True) >= 2, "resource sampling is incomplete")
    for field, key, allowance in [("peakRssBytes", "rss_bytes", 32 * 1024**2),
                                   ("peakHighWaterBytes", "high_water_bytes", 32 * 1024**2),
                                   ("peakThreads", "threads", 2)]:
        peak = uint(value[field], True)
        require(max(before[key], after[key]) <= peak <= before[key] + allowance, "daemon growth gate failed")
    require(uint(value["peakFileDescriptors"], True) >= max(before["file_descriptors"], after["file_descriptors"]),
            "daemon FD peak is inconsistent")


def transport(value):
    require(isinstance(value, dict) and set(value) == set(ZERO + ["connectionsAdmitted", "connectionsClosed",
            "activeConnections", "handshakeStarted", "handshakeSucceeded", "configurationGeneration",
            "configurationAvailable"]), "transport fields differ")
    for name, counter in value.items():
        if name == "configurationAvailable":
            require(counter is True, "TLS configuration is unavailable")
        else:
            uint(counter)
    require(value["configurationGeneration"] == 1 and value["activeConnections"] == 1, "TLS generation/baseline differs")
    require(all(value[name] == 0 for name in ZERO), "transport recorded errors or incomplete work")
    require(value["connectionsAdmitted"] == value["connectionsClosed"] + value["activeConnections"], "connection conservation failed")
    require(value["handshakeStarted"] == value["handshakeSucceeded"], "handshake conservation failed")


def float_equal(actual, expected):
    require(type(actual) in (float, int) and math.isfinite(actual) and abs(actual - expected) <= 1e-12,
            "paired statistics drifted")


def validate(report, certify=None, expected_commit=None, expected_tree=None):
    fields(report, "format passed certified admissible failure sourceCommit sourceTree sourceDirty architecture filesystem "
           "daemonBinaryBlake3 testBinaryBlake3 compiler kernel cpuAffinity sessionResumption tcpNodelay clientExecutor plan outcome")
    require(report.get("format") == "cognivium.inbound-tls-performance-report.v1"
            and report.get("passed") is True and report.get("failure") is None, "terminal report did not pass")
    plan, outcome = report["plan"], report["outcome"]
    fields(plan, "certify pairs handshakeRequests reusedRequests reconnectRequests warmupRequests armDeadlineSeconds "
           "totalDeadlineSeconds sampleIntervalMillis maximumPressurePercent")
    fields(outcome, "pressureBefore pressureAfter currentArm pressureObservations arms summaries")
    formal = plan["certify"]
    require(type(formal) is bool and (certify is None or formal is certify), "requested certification differs")
    pairs = uint(plan["pairs"], True)
    require(pairs <= 30 and (not formal or pairs == 30), "formal pair count reduced")
    require(plan["maximumPressurePercent"] == 5.0 and plan["warmupRequests"] == 16
            and plan["armDeadlineSeconds"] == 120 and plan["totalDeadlineSeconds"] == 1800
            and plan["sampleIntervalMillis"] == 10, "frozen policy changed")
    shapes = [uint(plan[key], True) for key in ["handshakeRequests", "reusedRequests", "reconnectRequests"]]
    require(all(4 <= n <= 512 for n in shapes) and (not formal or shapes == [128, 512, 128]), "formal operation shape reduced")
    for key, expected in [("sourceCommit", expected_commit), ("sourceTree", expected_tree)]:
        require(isinstance(report.get(key), str) and re.fullmatch(r"[0-9a-f]{40}", report[key])
                and (expected is None or expected == report[key]), "source identity mismatch")
    for key in ["daemonBinaryBlake3", "testBinaryBlake3"]:
        require(isinstance(report.get(key), str) and re.fullmatch(r"[0-9a-f]{64}", report[key]), "program digest absent")
    require(report.get("sourceDirty") is False or not formal, "certified source is dirty")
    require(report.get("sessionResumption") is False and report.get("tcpNodelay") is True
            and report.get("clientExecutor") == "current_thread", "client execution or handshake policy differs")
    require(report.get("architecture") in ["x86_64", "aarch64"] and report.get("filesystem") not in [None, "", "tmpfs", "ramfs"],
            "environment identity missing")
    arms, summaries = outcome["arms"], outcome["summaries"]
    require(len(arms) == 6 * pairs and len(summaries) == 3 and outcome["currentArm"] is None, "incomplete paired evidence")
    admitted = pressure(outcome["pressureBefore"]) & pressure(outcome["pressureAfter"])
    require(len(outcome["pressureObservations"]) == 2 * len(arms), "per-arm pressure audit is incomplete")
    identities, affinity, cursor = set(), None, 0
    for case, operations, summary in zip(CASES, shapes, summaries):
        values = {name: [] for name in ["oldWall", "newWall", "oldCpu", "newCpu", "oldRequests", "newRequests"]}
        for pair in range(pairs):
            for candidate in ([False, True] if pair % 2 == 0 else [True, False]):
                arm = arms[cursor]
                fields(arm, "scenario pair candidate freshCrl reuse operations wallNs requestLatenciesNs cpu socketCount "
                       "socketPortDigest cpuAffinity pressureBefore pressureAfter resources transportBefore transportAfter")
                for offset, phase in enumerate(["before", "after"]):
                    audit = outcome["pressureObservations"][cursor * 2 + offset]
                    fields(audit, "scenario pair candidate phase observed")
                    require(audit["scenario"] == case and audit["pair"] == pair and audit["candidate"] is candidate
                            and audit["phase"] == phase and audit["observed"] == arm["pressure" + phase.title()],
                            "pressure audit does not bind its arm")
                cursor += 1
                require(arm["scenario"] == case and type(arm["pair"]) is int and arm["pair"] == pair
                        and arm["candidate"] is candidate and arm["operations"] == operations, "paired order or count changed")
                reuse = case == "reused_authorized_request" or (case == "reuse_vs_reconnect" and candidate)
                require(arm["reuse"] is reuse and arm["freshCrl"] is (case == "reuse_vs_reconnect" or candidate), "security comparison changed")
                connections = 1 if reuse else operations
                require(arm["socketCount"] == connections and re.fullmatch(r"[0-9a-f]{64}", arm["socketPortDigest"]), "socket identity missing")
                current_affinity = arm["cpuAffinity"]
                require(isinstance(current_affinity, str) and current_affinity and (affinity is None or affinity == current_affinity), "CPU affinity drifted")
                affinity = current_affinity
                latency = arm["requestLatenciesNs"]
                require(len(latency) == operations, "per-request timings are incomplete")
                for value in latency:
                    uint(value, True)
                wall = uint(arm["wallNs"], True)
                require(sum(latency) <= wall, "per-request timings exceed the enclosing timer")
                cpu = uint(arm["cpu"]["execution_ns"], True)
                fields(arm["cpu"], "execution_ns run_delay_ns timeslices")
                uint(arm["cpu"]["run_delay_ns"])
                uint(arm["cpu"]["timeslices"])
                prefix = "new" if candidate else "old"
                values[prefix + "Wall"].append(wall // operations)
                values[prefix + "Cpu"].append(cpu // operations)
                values[prefix + "Requests"].extend(latency)
                resources(arm["resources"], identities)
                before, after = arm["transportBefore"], arm["transportAfter"]
                transport(before)
                transport(after)
                for field in ["connectionsAdmitted", "handshakeStarted", "handshakeSucceeded"]:
                    require(after[field] - before[field] == connections, "fresh mTLS handshake proof differs")
                admitted &= pressure(arm["pressureBefore"]) & pressure(arm["pressureAfter"])
        require(summary["scenario"] == case and summary["pairs"] == pairs, "scenario summary differs")
        fields(summary, "scenario pairs referenceWall candidateWall referenceCpu candidateCpu referenceRequestLatency "
               "candidateRequestLatency wallChangeCi95 cpuChangeCi95 wallP95Ratio cpuP95Ratio numericPassed")
        for key, sample in [("referenceWall", "oldWall"), ("candidateWall", "newWall"),
                            ("referenceCpu", "oldCpu"), ("candidateCpu", "newCpu"),
                            ("referenceRequestLatency", "oldRequests"), ("candidateRequestLatency", "newRequests")]:
            require(summary[key] == distribution(values[sample]), "request or batch distribution differs")
        wall_ci, cpu_ci = interval(values["oldWall"], values["newWall"]), interval(values["oldCpu"], values["newCpu"])
        for key, expected in [("wallChangeCi95", wall_ci), ("cpuChangeCi95", cpu_ci)]:
            require(set(summary[key]) == set(expected), "bootstrap fields differ")
            for name, value in expected.items():
                float_equal(summary[key][name], value)
        wall_ratio = summary["candidateRequestLatency"]["p95_ns"] / summary["referenceRequestLatency"]["p95_ns"]
        cpu_ratio = summary["candidateCpu"]["p95_ns"] / summary["referenceCpu"]["p95_ns"]
        float_equal(summary["wallP95Ratio"], wall_ratio)
        float_equal(summary["cpuP95Ratio"], cpu_ratio)
        passed = ((wall_ci["upper"] + 1 <= 1.25 and wall_ratio <= 1.35) if case == CASES[0]
                  else (wall_ci["upper"] + 1 <= 1.10 and cpu_ci["upper"] + 1 <= 1.10 and wall_ratio <= 1.15)
                  if case == CASES[1] else wall_ratio <= 0.50)
        require(summary["numericPassed"] is passed and (not formal or passed), "performance threshold failed or misreported")
    require(report.get("admissible") is admitted and (not formal or admitted)
            and report.get("certified") is (formal and admitted), "admission or certification claim differs")
    require(report["cpuAffinity"] == affinity and isinstance(report["compiler"], str)
            and (not formal or report["compiler"].startswith("rustc 1.98.1 ")), "compiler or affinity identity differs")
    return {"pairs": pairs, "arms": len(arms), "certified": formal and admitted}


def load(path):
    with Path(path).open("rb") as source:
        data = source.read(16 * 1024 * 1024 + 1)
    require(len(data) <= 16 * 1024 * 1024, "report exceeds its byte bound")
    return json.loads(data, object_pairs_hook=cargo_artifact.unique_object,
                      parse_constant=lambda _: (_ for _ in ()).throw(ValueError("non-finite JSON number")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("--certify", type=int, choices=[0, 1], required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--tree", required=True)
    args = parser.parse_args()
    try:
        result = validate(load(args.report), bool(args.certify), args.commit, args.tree)
    except (ValueError, KeyError, TypeError, OverflowError, ZeroDivisionError, OSError) as error:
        raise SystemExit(f"TLS performance acceptance rejected: {error}") from error
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
