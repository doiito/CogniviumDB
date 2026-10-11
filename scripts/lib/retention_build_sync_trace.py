"""One isolated build's private sync attribution; never a latency certification."""
import json
import re
import sys

from retention_deadline_trace import bounded_text, classify, parse_sync

ATTEMPT = "RETENTION_BUILD_SYNC_ATTEMPT "
PHASE = "RETENTION_BUILD_SYNC_PHASE "
NAMES = ("initial", "capture", "profile", "exhausted-capture", "exhausted-profile",
         "exhausted-publish", "publish-open", "full-verify")


def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate diagnostic field")
        result[key] = value
    return result


def exact_ns(value):
    if not isinstance(value, str) or not re.fullmatch(r"0|[1-9][0-9]{0,38}", value):
        raise ValueError("invalid exact nanoseconds")
    number = int(value)
    if number > 2**128 - 1:
        raise ValueError("nanoseconds overflow")
    return number


def parse_events(text):
    identities, phases = [], []
    for line in text.splitlines():
        if line.startswith(ATTEMPT):
            identities.append(json.loads(line.removeprefix(ATTEMPT), object_pairs_hook=unique_fields))
        elif line.startswith(PHASE):
            phases.append(json.loads(line.removeprefix(PHASE), object_pairs_hook=unique_fields))
    if len(identities) != 1:
        raise ValueError("expected one isolated attempt identity")
    return validate_events(identities[0], phases)


def validate_events(identity, phases):
    """Shared closed phase contract; consumes fresh, locally owned event dictionaries."""
    if not isinstance(identity, dict) or set(identity) != {"pid", "root"}:
        raise ValueError("invalid attempt fields")
    root = identity["root"]
    if (type(identity["pid"]) is not int or not 1 <= identity["pid"] <= 2**32 - 1 or
            not isinstance(root, str) or not root.startswith("/") or root.endswith("/") or
            len(root.encode("utf-8")) > 4096):
        raise ValueError("invalid attempt identity")
    if len(phases) not in (7, 8):
        raise ValueError("missing or excess build phases")
    previous = None
    for expected, event in zip(NAMES, phases):
        if not isinstance(event, dict) or set(event) != {"phase", "unix_ns", "elapsed_ns", "capture_ns"}:
            raise ValueError("invalid phase fields")
        if event["phase"] != expected:
            raise ValueError("missing, duplicate or reordered phase")
        for key in ("unix_ns", "elapsed_ns", "capture_ns"):
            event[key] = exact_ns(event[key])
        if event["capture_ns"] > event["elapsed_ns"]:
            raise ValueError("capture exceeds elapsed")
        if previous is not None:
            wall = event["unix_ns"] - previous["unix_ns"]
            elapsed = event["elapsed_ns"] - previous["elapsed_ns"]
            if min(wall, elapsed) < 0 or abs(wall - elapsed) > 100_000_000:
                raise ValueError("wall/monotonic clocks disagree")
        previous = event
    return identity, phases


def correlate(identity, phases, calls):
    start, end = phases[5:7]
    begin, stop = start["unix_ns"], end["unix_ns"]
    root = identity["root"]
    selected = [call for call in calls if (call.path == root or call.path.startswith(root + "/"))
                and call.start_ns < stop and call.end_ns > begin]
    if len({call.tid for call in selected}) > 1:
        raise ValueError("unexpected concurrent synchronous build paths")
    ordered = sorted(selected, key=lambda call: call.start_ns)
    if any(left.end_ns > right.start_ns for left, right in zip(ordered, ordered[1:])):
        raise ValueError("overlapping synchronous calls")
    classes, total = {}, 0
    for call in selected:
        overlap = min(call.end_ns, stop) - max(call.start_ns, begin)
        total += overlap
        item = classes.setdefault(classify(call.path),
                                  {"calls": 0, "overlap_ns": 0, "maximum_call_ns": 0, "errors": 0})
        item["calls"] += 1
        item["overlap_ns"] += overlap
        item["maximum_call_ns"] = max(item["maximum_call_ns"], call.duration_ns)
        item["errors"] += call.result != 0
    if total > stop - begin:
        raise ValueError("sync intervals exceed build interval")
    return {"phase": "publish-open", "wall_interval_ns": stop - begin,
            "monotonic_interval_ns": end["elapsed_ns"] - start["elapsed_ns"],
            "boundary_capture_ns": [start["capture_ns"], end["capture_ns"]],
            "sync_calls": len(selected), "sync_overlap_ns": total,
            "non_sync_interval_ns": stop - begin - total, "sync_classes": classes,
            "performance_certification": False}


def main(argv):
    if len(argv) != 2:
        raise ValueError("expected HARNESS_STDERR STRACE")
    identity, phases = parse_events(bounded_text(argv[0]))
    calls = parse_sync(bounded_text(argv[1]))
    result = correlate(identity, phases, calls)
    result.update({"stage_events": len(phases), "completed_sync_calls": len(calls),
                   "traced_sync_sum_ns": sum(call.duration_ns for call in calls),
                   "traced_sync_max_ns": max(call.duration_ns for call in calls)})
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (ValueError, OSError, UnicodeError) as error:
        print(f"build sync trace rejected: {error}", file=sys.stderr)
        sys.exit(1)
