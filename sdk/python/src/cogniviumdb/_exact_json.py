"""Bounded integer-only JSON, used for administrative logical DTOs."""

from __future__ import annotations

import json
from typing import Any

from .errors import ProtocolError


def load_exact_json(
    body: bytes,
    *,
    max_bytes: int = 131072,
    max_nodes: int = 16384,
    signed_numbers: bool = False,
) -> Any:
    if len(body) > max_bytes:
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
            parse_int=lambda number: _integer(number, signed_numbers),
            parse_float=_reject_number,
            parse_constant=_reject_number,
        )
        pending = [value]
        nodes = 0
        while pending:
            item = pending.pop()
            nodes += 1
            if nodes > max_nodes:
                raise ValueError("node limit")
            if isinstance(item, dict):
                pending.extend(item.values())
            elif isinstance(item, list):
                pending.extend(item)
            elif (
                signed_numbers
                and isinstance(item, str)
                and any(0xD800 <= ord(char) <= 0xDFFF for char in item)
            ):
                raise ValueError("invalid Unicode scalar")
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


def _integer(value: str, signed_numbers: bool) -> int:
    negative = value.startswith("-")
    digits = value[1:] if negative and signed_numbers else value
    if len(value) > 20 or not digits or not digits.isascii() or not digits.isdecimal():
        raise ValueError("not a supported integer")
    result = int(value)
    if negative:
        if not signed_numbers or result < -(1 << 63):
            raise ValueError("i64 underflow")
    elif result > (1 << 64) - 1:
        raise ValueError("u64 overflow")
    return result


def _reject_number(value: str) -> Any:
    raise ValueError("only unsigned integer JSON numbers are accepted")
