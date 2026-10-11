"""Instance-bound concurrent build diagnosis, not a performance certification."""
import json
import sys

from retention_build_sync_trace import correlate, unique_fields, exact_ns, validate_events
from retention_deadline_trace import bounded_text, parse_sync

SNAPSHOT = "RETENTION_BUILD_SYNC_SNAPSHOT "


def parse_snapshot(text):
    snapshots = []
    for line in text.splitlines():
        if line.startswith(SNAPSHOT):
            if len(line.encode("utf-8")) + 1 > 32768:
                raise ValueError("snapshot exceeds line bound")
            snapshots.append(json.loads(line.removeprefix(SNAPSHOT), object_pairs_hook=unique_fields))
    if len(snapshots) != 1:
        raise ValueError("expected exactly one instance-bound snapshot")
    snapshot = snapshots[0]
    if not isinstance(snapshot, dict) or set(snapshot) != {"pid", "root", "capture_failed", "phases"}:
        raise ValueError("invalid snapshot fields")
    if snapshot["capture_failed"] is not False:
        raise ValueError("failed or unavailable phase capture")
    phases = snapshot["phases"]
    if not isinstance(phases, list) or len(phases) not in (7, 8):
        raise ValueError("missing or excess instance phases")
    projected, outcomes = [], []
    for phase in phases:
        if not isinstance(phase, dict) or set(phase) != {
                "phase", "unix_ns", "elapsed_ns", "capture_ns", "failed", "remaining_ns"}:
            raise ValueError("invalid instance phase fields")
        if type(phase["failed"]) is not bool:
            raise ValueError("invalid phase outcome")
        outcomes.append({"phase": phase["phase"], "failed": phase["failed"],
                         "remaining_ns": exact_ns(phase["remaining_ns"])})
        projected.append({key: phase[key] for key in ("phase", "unix_ns", "elapsed_ns", "capture_ns")})
    identity, projected = validate_events({key: snapshot[key] for key in ("pid", "root")}, projected)
    return identity, projected, outcomes


def main(argv):
    if len(argv) != 2:
        raise ValueError("expected HARNESS_STDERR STRACE")
    identity, phases, outcomes = parse_snapshot(bounded_text(argv[0]))
    calls = parse_sync(bounded_text(argv[1]))
    result = correlate(identity, phases, calls)
    result.update({"stage_events": len(phases), "stage_outcomes": outcomes,
                   "completed_sync_calls": len(calls),
                   "traced_sync_sum_ns": sum(call.duration_ns for call in calls),
                   "traced_sync_max_ns": max(call.duration_ns for call in calls)})
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (ValueError, OSError, UnicodeError) as error:
        print(f"batch build sync trace rejected: {error}", file=sys.stderr)
        sys.exit(1)
