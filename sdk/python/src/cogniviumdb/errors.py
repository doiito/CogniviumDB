from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .retention_write_models import RetentionBuildProgress


class CogniviumError(Exception):
    """Base class for stable SDK failures."""


class ConfigurationError(CogniviumError):
    pass


class InvalidRequestError(CogniviumError):
    pass


@dataclass(eq=False)
class RequestTooLargeError(CogniviumError):
    limit: int

    def __str__(self) -> str:
        return f"request exceeded the configured {self.limit}-byte limit"


@dataclass(eq=False)
class ResponseTooLargeError(CogniviumError):
    limit: int

    def __str__(self) -> str:
        return f"response exceeded the configured {self.limit}-byte limit"


class TransportError(CogniviumError):
    pass


class RequestTimeoutError(TransportError):
    pass


class RequestCancelledError(TransportError):
    pass


class ProtocolError(CogniviumError):
    pass


@dataclass(eq=False)
class ServerError(CogniviumError):
    status: int
    code: str
    retryable: bool
    message: str
    trace_id: str
    details: Mapping[str, str]
    raw: Mapping[str, Any]
    raw_body: bytes

    def retention_build_progress(self) -> RetentionBuildProgress | None:
        from .retention_progress import parse_build_progress

        raw = self.details.get("retention_build_progress_v1")
        return None if raw is None else parse_build_progress(raw)

    def __str__(self) -> str:
        return f"CogniviumDB HTTP {self.status} {self.code} (trace {self.trace_id})"

    def __repr__(self) -> str:
        return (
            "ServerError("
            f"status={self.status!r}, code={self.code!r}, retryable={self.retryable!r}, "
            f"trace_id={self.trace_id!r}, details={dict(self.details)!r}, "
            f"raw_body_bytes={len(self.raw_body)!r})"
        )
