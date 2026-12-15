from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

RetentionLifecycleState = Literal["building", "ready", "active", "retired", "reclaimed", "failed"]
RetentionRuntimePhase = Literal["unavailable", "opening", "active", "fenced"]


@dataclass(frozen=True)
class RetentionReadRequest:
    deadline_ms: int = 1000


@dataclass(frozen=True)
class RetentionGenerationsRequest:
    state: RetentionLifecycleState | None = None
    continuation: str | None = None
    limit: int = 64
    maximum_examined: int = 256
    maximum_output_bytes: int = 32768
    deadline_ms: int = 1000


@dataclass(frozen=True)
class RetentionGenerationMetadata:
    generation: int
    state: RetentionLifecycleState
    target_seq: int
    base_seq: int
    delta_seq: int
    artifact_bytes: int | None
    activated_at: int | None
    retired_at: int | None
    reclaimed_at: int | None
    has_failure: bool


@dataclass(frozen=True)
class RetentionGenerationsResponse:
    rows: tuple[RetentionGenerationMetadata, ...]
    revision: int
    examined: int
    continuation: str | None


@dataclass(frozen=True)
class RetentionHealthResponse:
    catalog_revision: int
    total_generations: int
    building: int
    ready: int
    active: int
    retired: int
    reclaimed: int
    failed: int
    provider_config_bytes: int
    referenced_artifact_bytes: int
    catalog_active_generation: int | None
    runtime_phase: RetentionRuntimePhase
    runtime_generation: int | None
    runtime_durable_head: int | None
    runtime_has_error: bool
