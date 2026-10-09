"""Bounded integer-only JSON, used for administrative logical DTOs."""

from __future__ import annotations

import json
from typing import Any

from .errors import ProtocolError


def load_exact_json(body: bytes) -> Any:
    if len(body) > 131072:
        raise ProtocolError("logical JSON exceeds its byte limit")
    try:
        text = body.decode("utf-8")
        depth = 0
        quoted = escaped = False
        for char in text:
            if quoted:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == '"':
                    quoted = False
            elif char == '"':
                quoted = True
            elif char in "[{":
                depth += 1
                if depth > 16:
                    raise ValueError("depth limit")
            elif char in "]}":
                depth -= 1
        value = json.loads(
            text,
            object_pairs_hook=_object,
            parse_int=_integer,
            parse_float=_reject_number,
            parse_constant=_reject_number,
        )
        pending = [value]
        nodes = 0
        while pending:
            item = pending.pop()
            nodes += 1
            if nodes > 16384:
                raise ValueError("node limit")
            if isinstance(item, dict):
                pending.extend(item.values())
            elif isinstance(item, list):
                pending.extend(item)
        return value
    except (UnicodeError, ValueError, RecursionError) as error:
        raise ProtocolError("invalid bounded integer JSON") from error


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    output: dict[str, Any] = {}
    for key, value in pairs:
        if key in output:
            raise ValueError("duplicate JSON key")
        output[key] = value
    return output


def _integer(value: str) -> int:
    if len(value) > 20 or not value.isascii() or not value.isdecimal():
        raise ValueError("not an unsigned integer")
    result = int(value)
    if result > (1 << 64) - 1:
        raise ValueError("u64 overflow")
    return result


def _reject_number(value: str) -> Any:
    raise ValueError("only unsigned integer JSON numbers are accepted")
