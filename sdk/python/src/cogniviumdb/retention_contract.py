"""Pure shared administrative text and transport bounds."""

from __future__ import annotations

import math
from typing import Any

from .config import MAX_TIMEOUT_SECONDS
from .errors import InvalidRequestError


def validate_timeout(timeout: float | None) -> None:
    if timeout is not None and (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or timeout <= 0
        or timeout > MAX_TIMEOUT_SECONDS
        or not math.isfinite(timeout)
    ):
        raise InvalidRequestError("invalid retention transport timeout")


def valid_trace(trace: Any) -> bool:
    try:
        return (
            isinstance(trace, str)
            and 1 <= len(trace.encode("utf-8")) <= 128
            and trace.strip() == trace
            and not any(ord(char) < 32 or ord(char) == 127 for char in trace)
        )
    except UnicodeError:
        return False
