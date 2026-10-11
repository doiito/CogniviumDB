"""Strict fsync/phase correlation for private diagnostic evidence, not performance certification."""
from dataclasses import dataclass
from decimal import Decimal
import json
from pathlib import Path
import re
import sys

PREFIX = "RETENTION_TEST_STAGE "
STAMP = re.compile(r"^(\d+)\s+(\d+\.\d+)\s+(.*)$")
CALL = re.compile(r"^(fsync|fdatasync)\((.*)$")
RESUME = re.compile(r"^<\.\.\. (fsync|fdatasync) resumed>(.*)$")
FINISH = re.compile(r"\)\s+=\s+(-?\d+)(?:\s+.*?)?\s+<([0-9]+\.[0-9]+)>$")
FD = re.compile(r"^\d+<([^>]+)>")
UNKNOWN = re.compile(r"^\d+<([^>]+)>\s*\)\s+=\s+\?$")
KILLED = re.compile(r"^\+\+\+ killed by (SIGTERM|SIGKILL) \+\+\+$")
MAX_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class Sync:
    tid: int
    start_ns: int
    duration_ns: int
    operation: str
    path: str
    result: int

    @property
    def end_ns(self):
        return self.start_ns + self.duration_ns


@dataclass(frozen=True)
class TerminatedSync:
    tid: int
    start_ns: int
    unavailable_ns: int | None
    termination_ns: int
    operation: str
    path: str
    signal: str


def nanoseconds(value):
    exact = Decimal(value) * 1_000_000_000
    if exact < 0 or exact != exact.to_integral_value():
        raise ValueError("invalid nanosecond timestamp")
    return int(exact)


def parse_sync(text):
    return parse_sync_trace(text)[0]


def parse_sync_trace(text, *, allow_terminated=False):
    """Keep unavailable termination observations separate from completed calls."""
    pending = {}
    unavailable = {}
    calls = []
    terminated = []
    for line in text.splitlines():
        match = STAMP.fullmatch(line)
        if not match:
            raise ValueError("trace line lacks tid/absolute timestamp")
        tid, stamp, body = match.groups()
        tid = int(tid)
        observed = start = nanoseconds(stamp)
        call, resume = CALL.fullmatch(body), RESUME.fullmatch(body)
        if call:
            if tid in pending or tid in unavailable:
                raise ValueError("second unfinished call for one tid")
            operation, tail = call.groups()
            if tail.endswith("<unfinished ...>"):
                pending[tid] = (start, operation, tail.removesuffix("<unfinished ...>"))
                continue
        elif resume:
            if tid not in pending:
                raise ValueError("resumed call without original")
            start, operation, first = pending.pop(tid)
            if operation != resume[1]:
                raise ValueError("resumed operation differs")
            tail = first + resume[2]
        else:
            if body.startswith(("+++ exited with ", "--- ", "+++ killed by ")):
                if body.startswith("+++ ") and (tid in pending or tid in unavailable):
                    killed = KILLED.fullmatch(body)
                    if not allow_terminated or killed is None:
                        raise ValueError("process terminated with unfinished sync")
                    if tid in unavailable:
                        start, unknown_at, operation, path = unavailable.pop(tid)
                    else:
                        start, operation, first = pending.pop(tid)
                        fd = re.fullmatch(r"\d+<([^>]+)>\s*", first)
                        if fd is None:
                            raise ValueError("terminated sync path absent")
                        path, unknown_at = fd[1], None
                    if observed < start or (unknown_at is not None and observed < unknown_at):
                        raise ValueError("termination precedes sync observation")
                    terminated.append(TerminatedSync(tid, start, unknown_at, observed,
                                                     operation, path, killed[1]))
                continue
            raise ValueError("unexpected syscall or trace syntax")
        finish = FINISH.search(tail)
        fd = FD.match(tail)
        unknown = UNKNOWN.fullmatch(tail)
        if allow_terminated and unknown is not None:
            if observed < start:
                raise ValueError("unavailable observation precedes sync")
            unavailable[tid] = (start, observed, operation, unknown[1])
            continue
        if finish is None or fd is None:
            raise ValueError("sync path/result/duration absent")
        calls.append(Sync(tid,start,nanoseconds(finish[2]),operation,fd[1],int(finish[1])))
    if pending or unavailable:
        raise ValueError("unmatched unfinished sync")
    if not calls:
        raise ValueError("no completed sync calls")
    return calls, terminated


def parse_stages(text):
    events = []
    for line in text.splitlines():
        if not line.startswith(PREFIX):
            continue
        event = json.loads(line.removeprefix(PREFIX))
        if set(event) != {"case","variant","root","pid","thread","stage","unix_ns","elapsed_us","remaining_us","source_calls","error"}:
            raise ValueError("unexpected stage shape")
        for field in ("case","variant","root","thread","stage"):
            if not isinstance(event[field],str) or not event[field]:
                raise ValueError("invalid stage identity")
        for field in ("pid","elapsed_us","source_calls"):
            if type(event[field]) is not int or event[field] < 0:
                raise ValueError("invalid stage counter")
        if type(event["unix_ns"]) is not str or not re.fullmatch(r"[0-9]+",event["unix_ns"]):
            raise ValueError("invalid stage timestamp")
        if event["remaining_us"] is not None and (type(event["remaining_us"]) is not int or event["remaining_us"] < 0):
            raise ValueError("invalid remaining deadline")
        if event["error"] is not None and not isinstance(event["error"],str):
            raise ValueError("invalid original error")
        events.append(event)
    if not events:
        raise ValueError("no stage events")
    return events


def classify(path):
    name = Path(path).name
    if name == "owner.cgm.tmp":
        return "scratch_owner"
    if name.startswith("run-") and name.endswith(".cgs"):
        return "scratch_run"
    if name.startswith(".cognivium-sort-"):
        return "scratch_directory"
    if name in ("scratch","staging","generations") or name.startswith("build-"):
        return "store_or_scratch_directory"
    if name.endswith((".data",".tree",".cgm")):
        return "artifact_or_manifest"
    return "other"


def correlate(events, calls):
    grouped = {}
    for event in events:
        grouped.setdefault((event["case"],event["variant"],event["root"]),[]).append(event)
    results = []
    for (case,variant,root), stages in grouped.items():
        by_name = {event['stage']:event for event in stages}
        if len(by_name) != len(stages):
            raise ValueError("duplicate phase for one attempt")
        start_name = "build_start" if "build_start" in by_name else "scope_start"
        end_name = "build_return" if start_name == "build_start" else "publication_return"
        if start_name not in by_name or end_name not in by_name:
            raise ValueError("attempt start/return missing")
        start, end = by_name[start_name],by_name[end_name]
        begin, stop = int(start['unix_ns']),int(end['unix_ns'])
        elapsed = (end['elapsed_us']-start['elapsed_us'])*1000
        if stop < begin or elapsed < 0 or abs((stop-begin)-elapsed)>100_000_000:
            raise ValueError("wall/monotonic clocks disagree")
        selected = [call for call in calls if (call.path==root or call.path.startswith(root+'/')) and call.start_ns<stop and call.end_ns>begin]
        overlap = [max(0,min(call.end_ns,stop)-max(call.start_ns,begin)) for call in selected]
        tids = sorted({call.tid for call in selected})
        if len(tids)>1:
            raise ValueError("one attempt's synchronous paths span unexpected threads")
        sync_ns=sum(overlap)
        if sync_ns>stop-begin:
            raise ValueError("sync interval sum exceeds synchronous attempt")
        classes={}
        for call,duration in zip(selected,overlap):
            item=classes.setdefault(classify(call.path),{'calls':0,'overlap_ns':0,'maximum_call_ns':0,'errors':0})
            item['calls']+=1;item['overlap_ns']+=duration
            item['maximum_call_ns']=max(item['maximum_call_ns'],call.duration_ns)
            item['errors']+=int(call.result!=0)
        phase = 'returned_success' if end['error'] is None else 'returned_error'
        if end_name=='publication_return':
            phase='replay_wait_expired' if 'replay_wait_expired' in by_name else 'not_reached_replay'
        results.append({'case':case,'variant':variant,'root':root,'stage_names':list(by_name),
                        'phase':phase,'source_calls':end['source_calls'],'original_error':end['error'],
                        'elapsed_ns':elapsed,'wall_interval_ns':stop-begin,'sync_overlap_ns':sync_ns,
                        'non_sync_interval_ns':stop-begin-sync_ns,'remaining_us':end['remaining_us'],
                        'sync_calls':len(selected),'tids':tids,'sync_classes':classes})
    return results


def bounded_text(path):
    with Path(path).open('rb') as stream:
        body=stream.read(MAX_BYTES+1)
    if len(body)>MAX_BYTES:
        raise ValueError('diagnostic input exceeds byte cap')
    return body.decode('utf-8',errors='strict')


def main(argv):
    if len(argv)!=2:
        raise ValueError('expected HARNESS_STDERR STRACE')
    events=parse_stages(bounded_text(argv[0]));calls=parse_sync(bounded_text(argv[1]))
    print(json.dumps({'stage_events':len(events),'completed_sync_calls':len(calls),
                      'traced_sync_sum_ns':sum(call.duration_ns for call in calls),
                      'traced_sync_max_ns':max(call.duration_ns for call in calls),
                      'attempts':correlate(events,calls),'performance_certification':False},indent=2))


if __name__=='__main__':
    try:
        main(sys.argv[1:])
    except (ValueError,OSError,UnicodeError) as error:
        print(f'deadline trace rejected: {error}',file=sys.stderr)
        sys.exit(1)
