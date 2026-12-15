"""Immutable management requests, original receipts and independent observations."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal


@dataclass(frozen=True)
class RetentionRegisterRequest:
    provider: str
    options_json: str = field(repr=False)
    deadline_ms: int = 1000


@dataclass(frozen=True)
class RetentionBuildRequest:
    deadline_ms: int = 3_600_000
    maximum_workspace_bytes: int = 64 * 1024**3
    maximum_external_scratch_bytes: int = 64 * 1024**3
    maximum_combined_device_bytes: int = 128 * 1024**3
    maximum_operation_memory_bytes: int = 512 * 1024**2
    maximum_candidates: int = 10_000_000
    maximum_logical_io_bytes: int = 128 * 1024**3
    maximum_device_io_bytes: int = 256 * 1024**3
    maximum_metadata_operations: int = 1_000_000


@dataclass(frozen=True)
class RetentionFailRequest:
    failure_code: str
    deadline_ms: int = 1000


@dataclass(frozen=True)
class RetentionSwitchLimits:
    deadline_ms: int = 30_000
    maximum_candidates: int = 10_000_000
    maximum_logical_io_bytes: int = 128 * 1024**3
    maximum_device_io_bytes: int = 256 * 1024**3
    maximum_metadata_operations: int = 1_000_000
    maximum_tail_commits: int = 64


@dataclass(frozen=True)
class RetentionSwitchRequest:
    expected_active: int | None
    limits: RetentionSwitchLimits = field(default_factory=RetentionSwitchLimits)


@dataclass(frozen=True)
class RetentionWriteResponse:
    generation: int
    state: Literal["building", "ready", "failed", "active"]
    commit_seq: int
    trace_id: str
    idempotent_replay: bool


@dataclass(frozen=True)
class RetentionBuildIoProgress:
    admitted_data_bytes: int
    data_operations: int
    completed_data_bytes: int
    completed_read_bytes: int
    completed_write_bytes: int
    completed_unclassified_bytes: int
    metadata_operations: int
    bootstrap_metadata_operations: int
    failed_operations: int
    cancelled_operations: int


@dataclass(frozen=True)
class RetentionBuildProgress:
    version: Literal[1]
    recovered_publication_bytes: int
    io: RetentionBuildIoProgress | None
    remaining_candidates: int | None
    remaining_logical_io_bytes: int | None
