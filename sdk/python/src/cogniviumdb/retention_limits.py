"""Shared exact inspection/switch resource bounds; never expands a caller's budget."""

from __future__ import annotations

from collections.abc import Mapping

from ._wire import MAX_U64
from .retention import _bounded


def validate_limits(limits: Mapping[str, int]) -> None:
    for name, value in limits.items():
        maximum = 604800000 if name == "deadline_ms" else MAX_U64
        if name == "maximum_tail_commits":
            maximum = 64
        _bounded(value, 1, maximum)
