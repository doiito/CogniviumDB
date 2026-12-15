"""Immutable remote locators and observations, not native leases or capabilities."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

from .retention_write_models import RetentionSwitchLimits


@dataclass(frozen=True)
class RetentionCatchUpRequest:
    generation: int
    limits: RetentionSwitchLimits = field(default_factory=RetentionSwitchLimits)


@dataclass(frozen=True)
class RetentionCatchUpSessionRequest:
    session: str = field(repr=False)


@dataclass(frozen=True)
class RetentionCatchUpSessionSwitchRequest:
    session: str = field(repr=False)
    expected_active: int | None


@dataclass(frozen=True)
class RetentionCatchUpResponse:
    generation: int
    state: Literal["ready", "active", "retired"]
    base_seq: int
    catalog_revision: int
    observed_head: int
    full_artifact: bool
    checked_artifacts: int
    checked_dependencies: int
    checked_pages: int
    checked_bytes: int
    examined_commits: int
    applied_commits: int
    applied_mutations: int
    examined_candidates: int
    logical_io_bytes: int
    device_read_bytes: int
    device_write_bytes: int
    device_metadata_operations: int


@dataclass(frozen=True)
class RetentionCatchUpSessionResponse:
    session: str = field(repr=False)
    observation: RetentionCatchUpResponse


@dataclass(frozen=True)
class RetentionCatchUpCancelled:
    released: Literal[True]
