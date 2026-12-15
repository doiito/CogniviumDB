"""Immutable fresh base-artifact inspection requests and complete proofs."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal


@dataclass(frozen=True)
class RetentionInspectionLimits:
    deadline_ms: int = 30_000
    maximum_candidates: int = 10_000_000
    maximum_logical_io_bytes: int = 128 * 1024**3
    maximum_device_io_bytes: int = 256 * 1024**3
    maximum_metadata_operations: int = 1_000_000


@dataclass(frozen=True)
class RetentionScrubRequest:
    limits: RetentionInspectionLimits = field(default_factory=RetentionInspectionLimits)


@dataclass(frozen=True)
class RetentionScrubResponse:
    generation: int
    state: Literal["ready", "active", "retired"]
    base_seq: int
    catalog_revision: int
    scope: Literal["base_artifact"]
    full_artifact: bool
    checked_artifacts: int
    checked_dependencies: int
    checked_pages: int
    checked_bytes: int
    examined_candidates: int
    logical_io_bytes: int
    device_read_bytes: int
    device_write_bytes: int
    device_metadata_operations: int
