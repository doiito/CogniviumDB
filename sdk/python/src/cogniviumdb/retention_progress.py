"""Known bounded observation parser; never substitutes for the original error."""

from __future__ import annotations

from dataclasses import fields

from ._exact_json import load_exact_json
from ._wire import _nullable_uint, _uint
from .errors import ProtocolError
from .retention import _closed
from .retention_write_models import RetentionBuildIoProgress, RetentionBuildProgress


def parse_build_progress(raw: str) -> RetentionBuildProgress:
    try:
        if not isinstance(raw, str) or not 1 <= len(raw) <= 2048:
            raise ProtocolError("retention progress byte limit")
        body = raw.encode("utf-8")
    except UnicodeError as error:
        raise ProtocolError("invalid retention progress UTF-8") from error
    if len(body) > 2048:
        raise ProtocolError("retention progress byte limit")
    item = _closed(
        load_exact_json(body),
        (
            "version",
            "recovered_publication_bytes",
            "io",
            "remaining_candidates",
            "remaining_logical_io_bytes",
        ),
    )
    if _uint(item, "version", "progress") != 1:
        raise ProtocolError("unknown retention progress version")
    io = None
    if item["io"] is not None:
        names = tuple(field.name for field in fields(RetentionBuildIoProgress))
        values = _closed(item["io"], names)
        io = RetentionBuildIoProgress(**{name: _uint(values, name, "progress") for name in names})
    return RetentionBuildProgress(
        1,
        _uint(item, "recovered_publication_bytes", "progress"),
        io,
        _nullable_uint(item, "remaining_candidates", "progress"),
        _nullable_uint(item, "remaining_logical_io_bytes", "progress"),
    )
