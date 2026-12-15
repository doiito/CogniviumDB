from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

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


class _RpcError(Protocol):
    def code(self) -> object: ...

    def details(self) -> str: ...


_GRPC_RESOURCE_CODES = frozenset(
    {
        "QUERY_RESULT_MEMORY",
        "QUERY_WIRE_MEMORY",
        "QUERY_GRPC_FRAME_MEMORY",
        "SECURITY_QUERY_BUDGET",
        "SECURITY_QUERY_ROWS",
        "QUERY_PAGE_CAPACITY",
        "ORDERED_IDENTITY_STALE",
        "OBJECT_POLICY_READ_BUSY",
        "OBJECT_LABEL_READ_BUSY",
        "OBJECT_SECURITY_HEALTH_BUSY",
    }
)
_GRPC_RETRYABLE_STATUS = frozenset({"ABORTED", "RESOURCE_EXHAUSTED", "UNAVAILABLE"})


@dataclass(eq=False, frozen=True)
class GrpcServerError(CogniviumError):
    status: str
    retryable: bool
    resource_code: str | None = None

    @classmethod
    def from_rpc_error(cls, error: _RpcError) -> GrpcServerError:
        status_value = error.code()
        candidate = getattr(status_value, "name", None)
        status = candidate if isinstance(candidate, str) and candidate.isidentifier() else "UNKNOWN"
        resource_code = None
        if status == "RESOURCE_EXHAUSTED":
            try:
                details = error.details()
            except Exception:
                details = ""
            if details in _GRPC_RESOURCE_CODES:
                resource_code = details
        return cls(status, status in _GRPC_RETRYABLE_STATUS, resource_code)

    def __str__(self) -> str:
        suffix = f" ({self.resource_code})" if self.resource_code is not None else ""
        return f"CogniviumDB gRPC {self.status}{suffix}"

    def __repr__(self) -> str:
        return (
            "GrpcServerError("
            f"status={self.status!r}, retryable={self.retryable!r}, "
            f"resource_code={self.resource_code!r})"
        )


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
