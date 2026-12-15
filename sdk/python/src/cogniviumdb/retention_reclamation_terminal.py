"""Original logical set and this-attempt physical observation stay distinct."""

from __future__ import annotations

from ._exact_json import load_exact_json
from ._wire import MAX_U64, _boolean, _uint
from .errors import ProtocolError
from .retention import _closed
from .retention_contract import valid_trace
from .retention_reclamation import TerminalCommand
from .retention_reclamation_models import (
    RetentionTerminalHttpResponse,
    RetentionTerminalProgress,
    RetentionTerminalResponse,
)


def parse_terminal(body: bytes, command: TerminalCommand) -> RetentionTerminalHttpResponse:
    if len(body) > 8192:
        raise ProtocolError("terminal response byte limit")
    outcome = _closed(load_exact_json(body), ("receipt", "physical_progress"))
    receipt = _closed(
        outcome["receipt"],
        ("operation", "generations", "state", "commit_seq", "trace_id", "idempotent_replay"),
    )
    commit = _uint(receipt, "commit_seq", "terminal receipt")
    replay = _boolean(receipt, "idempotent_replay", "terminal receipt")
    raw_set = receipt["generations"]
    if not isinstance(raw_set, list) or len(raw_set) != len(command[3]):
        raise ProtocolError("invalid terminal receipt set")
    generations = tuple(_uint({"id": value}, "id", "terminal receipt") for value in raw_set)
    if (
        receipt["operation"] != command[2]
        or generations != command[3]
        or receipt["state"] != "reclaimed"
        or commit == 0
        or not valid_trace(receipt["trace_id"])
        or replay == (outcome["physical_progress"] is not None)
    ):
        raise ProtocolError("invalid original terminal receipt")
    progress = None
    if outcome["physical_progress"] is not None:
        raw = _closed(
            outcome["physical_progress"], ("quarantined", "quarantined_bytes", "physical_pending")
        )
        progress = RetentionTerminalProgress(
            *(
                _uint(raw, name, "terminal progress")
                for name in ("quarantined", "quarantined_bytes", "physical_pending")
            )
        )
        total = progress.quarantined + progress.physical_pending
        if (
            total > MAX_U64
            or total > len(generations)
            or (command[2] == "reclaim_retired" and total != len(generations))
            or (progress.quarantined == 0 and progress.quarantined_bytes != 0)
        ):
            raise ProtocolError("invalid terminal physical counts")
    return RetentionTerminalHttpResponse(
        RetentionTerminalResponse(
            command[2], generations, "reclaimed", commit, receipt["trace_id"], replay
        ),
        progress,
    )
