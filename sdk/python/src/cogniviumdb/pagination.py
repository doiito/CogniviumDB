from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import Any, Literal

from .errors import InvalidRequestError, ProtocolError, RequestTimeoutError

QueryPageExecution = Literal["materialized", "streaming", "auto"]


@dataclass(frozen=True)
class QueryPage:
    rows: list[Any]
    continuation: str | None
    complete: bool


def remaining_page_time(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise RequestTimeoutError("query page iterator deadline expired")
    return remaining


def validate_iterator_limits(
    *,
    page_rows: int,
    max_pages: int,
    max_rows: int,
    total_timeout: float,
) -> None:
    if isinstance(page_rows, bool) or not 1 <= page_rows <= 4096:
        raise InvalidRequestError("page_rows must be within 1..=4096")
    if isinstance(max_pages, bool) or not 1 <= max_pages <= 10_000:
        raise InvalidRequestError("max_pages must be within 1..=10000")
    if isinstance(max_rows, bool) or not 1 <= max_rows <= 10_000_000:
        raise InvalidRequestError("max_rows must be within 1..=10000000")
    if not math.isfinite(total_timeout) or total_timeout <= 0:
        raise InvalidRequestError("total_timeout must be positive and finite")


def parse_query_page(value: Any) -> QueryPage:
    if not isinstance(value, dict):
        raise ProtocolError("query page response is not an object")
    rows = value.get("rows")
    continuation = value.get("continuation")
    complete = value.get("complete")
    if (
        not isinstance(rows, list)
        or not isinstance(complete, bool)
        or (continuation is not None and not isinstance(continuation, str))
    ):
        raise ProtocolError("query page response has invalid rows or continuation")
    if complete and continuation is not None:
        raise ProtocolError("complete query page unexpectedly returned a continuation")
    if not complete and (continuation is None or not 1 <= len(continuation) <= 128):
        raise ProtocolError("incomplete query page omitted a bounded continuation")
    return QueryPage(rows, continuation, complete)
