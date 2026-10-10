"""Immutable advisory pages and original logical terminal truth."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

from .retention_models import RetentionLifecycleState
from .retention_scrub_models import RetentionInspectionLimits

RetentionTerminalKind = Literal["reclaim_retired", "discard_failed"]
RetentionReclamationDisposition = Literal[
    "eligible", "busy", "grace_pending", "incompatible_lifecycle"
]


@dataclass(frozen=True)
class RetentionReclamationPlanRequest:
    operation: RetentionTerminalKind
    minimum_retired_commits: int = 1
    continuation: str | None = None
    limit: int = 64
    maximum_examined: int = 256
    maximum_output_bytes: int = 32768
    limits: RetentionInspectionLimits = field(default_factory=RetentionInspectionLimits)


@dataclass(frozen=True)
class RetentionReclamationPlanRow:
    generation: int
    state: RetentionLifecycleState
    retired_at: int | None
    artifact_bytes: int | None
    disposition: RetentionReclamationDisposition


@dataclass(frozen=True)
class RetentionReclamationPlanResponse:
    operation: RetentionTerminalKind
    revision: int
    observed_head: int
    minimum_retired_commits: int
    examined: int
    rows: tuple[RetentionReclamationPlanRow, ...]
    continuation: str | None


@dataclass(frozen=True)
class RetentionReclaimRequest:
    generations: tuple[int, ...]
    expected_catalog_revision: int
    minimum_retired_commits: int = 1
    limits: RetentionInspectionLimits = field(default_factory=RetentionInspectionLimits)


@dataclass(frozen=True)
class RetentionDiscardFailedRequest:
    generations: tuple[int, ...]
    expected_catalog_revision: int
    limits: RetentionInspectionLimits = field(default_factory=RetentionInspectionLimits)


@dataclass(frozen=True)
class RetentionTerminalResponse:
    operation: RetentionTerminalKind
    generations: tuple[int, ...]
    state: Literal["reclaimed"]
    commit_seq: int
    trace_id: str
    idempotent_replay: bool


@dataclass(frozen=True)
class RetentionTerminalProgress:
    quarantined: int
    quarantined_bytes: int
    physical_pending: int


@dataclass(frozen=True)
class RetentionTerminalHttpResponse:
    receipt: RetentionTerminalResponse
    physical_progress: RetentionTerminalProgress | None
