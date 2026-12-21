"""Bounded production gRPC query consumers.

Install the optional ``cogniviumdb[grpc]`` extra before importing this module.
"""

from __future__ import annotations

import json
import math
from collections.abc import AsyncIterator, Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Literal, Protocol, cast
from urllib.parse import urlsplit

import grpc

from cognivium.query.v1 import query_pb2, query_pb2_grpc, sql_pb2, sql_pb2_grpc

from .config import MAX_MESSAGE_BYTES, ClientConfig
from .errors import (
    CogniviumError,
    ConfigurationError,
    GrpcServerError,
    InvalidRequestError,
    ProtocolError,
    RequestCancelledError,
    RequestTimeoutError,
    RequestTooLargeError,
    ResponseTooLargeError,
    TransportError,
)
from .pagination import QueryPage, QueryPageExecution, parse_query_page, validate_iterator_limits
from .tls import (
    MAXIMUM_CA_BYTES,
    MAXIMUM_CERTIFICATE_BYTES,
    MAXIMUM_PRIVATE_KEY_BYTES,
    _read_stable_bytes,
)

GrpcMetadata = tuple[tuple[str, str], ...]
_ExecutionValue = Literal[1, 2, 3]
_GRPC_ENVELOPE_BYTES = 1024
_MAX_CONTEXT_BYTES = 256


class _SyncCall(Protocol):
    def __iter__(self) -> Iterator[query_pb2.QueryPage]: ...

    def __next__(self) -> query_pb2.QueryPage: ...

    def cancel(self) -> bool: ...


class _AsyncCall(Protocol):
    def __aiter__(self) -> AsyncIterator[query_pb2.QueryPage]: ...

    def cancel(self) -> bool: ...


@dataclass(frozen=True)
class _PreparedStream:
    request: query_pb2.StreamPagesRequest
    metadata: GrpcMetadata
    timeout: float
    max_pages: int
    max_rows: int
    max_stream_bytes: int
    max_page_bytes: int


@dataclass
class _StreamLimits:
    max_pages: int
    max_rows: int
    max_stream_bytes: int
    max_page_bytes: int
    pages: int = 0
    rows: int = 0
    stream_bytes: int = 0
    saw_complete: bool = False

    def accept(self, page_json: bytes) -> QueryPage:
        if self.saw_complete:
            raise ProtocolError("gRPC query stream returned data after its complete page")
        if len(page_json) > self.max_page_bytes:
            raise ResponseTooLargeError(self.max_page_bytes)
        projected_bytes = self.stream_bytes + len(page_json)
        if projected_bytes > self.max_stream_bytes:
            raise ResponseTooLargeError(self.max_stream_bytes)
        if self.pages + 1 > self.max_pages:
            raise InvalidRequestError("gRPC query stream exceeded max_pages")
        page = _decode_page(page_json, self.max_page_bytes)
        projected_rows = self.rows + len(page.rows)
        if projected_rows > self.max_rows:
            raise InvalidRequestError("gRPC query stream exceeded max_rows")
        self.pages += 1
        self.rows = projected_rows
        self.stream_bytes = projected_bytes
        self.saw_complete = page.complete
        return page

    def finish(self) -> None:
        if self.pages == 0 or not self.saw_complete:
            raise ProtocolError("gRPC query stream ended without a complete page")


class GrpcPageStream(Iterator[QueryPage]):
    """Synchronous page iterator with explicit cancellation ownership."""

    def __init__(self, call: _SyncCall, prepared: _PreparedStream) -> None:
        self._call = call
        self._limits = _limits(prepared)
        self._closed = False

    def __iter__(self) -> GrpcPageStream:
        return self

    def __next__(self) -> QueryPage:
        if self._closed:
            raise StopIteration
        try:
            message = next(self._call)
        except StopIteration:
            self._closed = True
            self._limits.finish()
            raise
        except grpc.RpcError as error:
            self._closed = True
            raise _mapped_rpc_error(error) from None
        try:
            return self._limits.accept(bytes(message.page_json))
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._call.cancel()

    def __enter__(self) -> GrpcPageStream:
        return self

    def __exit__(self, _type: object, _value: object, _traceback: object) -> None:
        self.close()


class AsyncGrpcPageStream(AsyncIterator[QueryPage]):
    """Asynchronous page iterator with explicit cancellation ownership."""

    def __init__(self, call: _AsyncCall, prepared: _PreparedStream) -> None:
        self._call = call
        self._iterator = call.__aiter__()
        self._limits = _limits(prepared)
        self._closed = False

    def __aiter__(self) -> AsyncGrpcPageStream:
        return self

    async def __anext__(self) -> QueryPage:
        if self._closed:
            raise StopAsyncIteration
        try:
            message = await self._iterator.__anext__()
        except StopAsyncIteration:
            self._closed = True
            self._limits.finish()
            raise
        except grpc.RpcError as error:
            self._closed = True
            raise _mapped_rpc_error(error) from None
        try:
            return self._limits.accept(bytes(message.page_json))
        except Exception:
            await self.aclose()
            raise

    async def aclose(self) -> None:
        if not self._closed:
            self._closed = True
            self._call.cancel()

    async def __aenter__(self) -> AsyncGrpcPageStream:
        return self

    async def __aexit__(self, _type: object, _value: object, _traceback: object) -> None:
        await self.aclose()


class GrpcQueryClient:
    """Synchronous, no-retry gRPC query client."""

    def __init__(self, config: ClientConfig) -> None:
        self._config = config
        self._closed = False
        self._channel = grpc.secure_channel(
            _target(config),
            _channel_credentials(config),
            options=_channel_options(config),
            compression=grpc.Compression.NoCompression,
        )
        self._stub = query_pb2_grpc.QueryServiceStub(self._channel)

    def query_sql(
        self,
        request: Mapping[str, Any],
        *,
        purpose: str | None = None,
        workspace: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Execute one bounded SQL query on a server built with SQL support."""
        if self._closed:
            raise TransportError("gRPC client is closed")
        message, duration, bounds, metadata = _prepare_sql(
            self._config, request, purpose, workspace, timeout
        )
        try:
            result = sql_pb2_grpc.SqlServiceStub(self._channel).Execute(
                message,
                timeout=duration,
                metadata=metadata,
                wait_for_ready=False,
                compression=grpc.Compression.NoCompression,
            )
        except grpc.RpcError as error:
            raise _mapped_rpc_error(error) from None
        return _decode_sql(result.result_json, self._config.max_response_bytes, bounds)

    def stream_pages(
        self,
        query: Mapping[str, Any],
        *,
        purpose: str | None = None,
        workspace: str | None = None,
        page_rows: int = 1000,
        execution: QueryPageExecution = "materialized",
        max_pages: int = 100,
        max_rows: int = 100_000,
        max_stream_bytes: int | None = None,
        total_timeout: float | None = None,
    ) -> GrpcPageStream:
        if self._closed:
            raise TransportError("gRPC client is closed")
        prepared = _prepare_stream(
            self._config,
            query,
            purpose=purpose,
            workspace=workspace,
            page_rows=page_rows,
            execution=execution,
            max_pages=max_pages,
            max_rows=max_rows,
            max_stream_bytes=max_stream_bytes,
            total_timeout=total_timeout,
        )
        call = cast(
            _SyncCall,
            self._stub.StreamPages(
                prepared.request,
                timeout=prepared.timeout,
                metadata=prepared.metadata,
                wait_for_ready=False,
                compression=grpc.Compression.NoCompression,
            ),
        )
        return GrpcPageStream(call, prepared)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._channel.close()

    def __enter__(self) -> GrpcQueryClient:
        return self

    def __exit__(self, _type: object, _value: object, _traceback: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"GrpcQueryClient(base_url={self._config.base_url!r}, closed={self._closed!r})"


class AsyncGrpcQueryClient:
    """Asynchronous, no-retry gRPC query client."""

    def __init__(self, config: ClientConfig) -> None:
        self._config = config
        self._closed = False
        self._channel = grpc.aio.secure_channel(
            _target(config),
            _channel_credentials(config),
            options=_channel_options(config),
            compression=grpc.Compression.NoCompression,
        )
        self._stub = query_pb2_grpc.QueryServiceStub(self._channel)

    async def query_sql(
        self,
        request: Mapping[str, Any],
        *,
        purpose: str | None = None,
        workspace: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Execute one bounded SQL query on a server built with SQL support."""
        if self._closed:
            raise TransportError("gRPC client is closed")
        message, duration, bounds, metadata = _prepare_sql(
            self._config, request, purpose, workspace, timeout
        )
        try:
            result = await sql_pb2_grpc.SqlServiceStub(self._channel).Execute(
                message,
                timeout=duration,
                metadata=metadata,
                wait_for_ready=False,
                compression=grpc.Compression.NoCompression,
            )
        except grpc.RpcError as error:
            raise _mapped_rpc_error(error) from None
        return _decode_sql(result.result_json, self._config.max_response_bytes, bounds)

    def stream_pages(
        self,
        query: Mapping[str, Any],
        *,
        purpose: str | None = None,
        workspace: str | None = None,
        page_rows: int = 1000,
        execution: QueryPageExecution = "materialized",
        max_pages: int = 100,
        max_rows: int = 100_000,
        max_stream_bytes: int | None = None,
        total_timeout: float | None = None,
    ) -> AsyncGrpcPageStream:
        if self._closed:
            raise TransportError("gRPC client is closed")
        prepared = _prepare_stream(
            self._config,
            query,
            purpose=purpose,
            workspace=workspace,
            page_rows=page_rows,
            execution=execution,
            max_pages=max_pages,
            max_rows=max_rows,
            max_stream_bytes=max_stream_bytes,
            total_timeout=total_timeout,
        )
        call = cast(
            _AsyncCall,
            self._stub.StreamPages(
                prepared.request,
                timeout=prepared.timeout,
                metadata=prepared.metadata,
                wait_for_ready=False,
                compression=grpc.Compression.NoCompression,
            ),
        )
        return AsyncGrpcPageStream(call, prepared)

    async def aclose(self) -> None:
        if not self._closed:
            self._closed = True
            await self._channel.close(grace=0.0)

    async def __aenter__(self) -> AsyncGrpcQueryClient:
        return self

    async def __aexit__(self, _type: object, _value: object, _traceback: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return f"AsyncGrpcQueryClient(base_url={self._config.base_url!r}, closed={self._closed!r})"


def _metadata(config: ClientConfig, purpose: str | None, workspace: str | None) -> GrpcMetadata:
    metadata: list[tuple[str, str]] = [
        ("authorization", f"Bearer {config.bearer_token}"),
    ]
    if purpose is not None:
        metadata.append(("x-cognivium-purpose", _context_value("purpose", purpose)))
    if workspace is not None:
        metadata.append(("x-cognivium-workspace", _context_value("workspace", workspace)))
    return tuple(metadata)


@dataclass(frozen=True)
class _SqlBounds:
    max_rows: int
    snapshot_seq: int | None
    valid_time: int | None


def _prepare_sql(
    config: ClientConfig,
    request: Mapping[str, Any],
    purpose: str | None,
    workspace: str | None,
    timeout: float | None,
) -> tuple[sql_pb2.SqlRequest, float, _SqlBounds, GrpcMetadata]:
    duration = config.request_timeout if timeout is None else timeout
    if (
        isinstance(duration, bool)
        or not isinstance(duration, (float, int))
        or not 0 < duration <= config.request_timeout
    ):
        raise InvalidRequestError("SQL timeout is outside the configured range")
    data = _encode_query(request)
    if len(data) > config.max_request_bytes:
        raise RequestTooLargeError(config.max_request_bytes)
    maximum = request.get("max_rows", 1000)
    if type(maximum) is not int or not 1 <= maximum <= 10_000:
        raise InvalidRequestError("SQL max_rows must be within 1..=10000")
    snapshot = request.get("snapshot_seq")
    valid_time = request.get("valid_time")
    if snapshot is not None and (type(snapshot) is not int or not 0 <= snapshot < 2**64):
        raise InvalidRequestError("SQL snapshot_seq must be an unsigned 64-bit integer")
    if valid_time is not None and (
        type(valid_time) is not int or not -(2**63) <= valid_time < 2**63
    ):
        raise InvalidRequestError("SQL valid_time must be a signed 64-bit integer")
    bounds = _SqlBounds(maximum, snapshot, valid_time)
    return (
        sql_pb2.SqlRequest(request_json=data),
        duration,
        bounds,
        _metadata(config, purpose, workspace),
    )


def _decode_sql(data: bytes, maximum: int, bounds: _SqlBounds) -> dict[str, Any]:
    value = _decode_json(data, maximum)
    if not isinstance(value, dict):
        raise ProtocolError("invalid SQL response")
    snapshot = value.get("snapshot_seq")
    valid_time = value.get("valid_time")
    rows = value.get("rows")
    columns = value.get("columns")
    if (
        type(snapshot) is not int
        or not 0 <= snapshot < 2**64
        or type(valid_time) is not int
        or not -(2**63) <= valid_time < 2**63
        or (bounds.snapshot_seq is not None and snapshot != bounds.snapshot_seq)
        or (bounds.valid_time is not None and valid_time != bounds.valid_time)
        or not isinstance(columns, list)
        or not all(isinstance(c, str) for c in columns)
        or not isinstance(rows, list)
        or len(rows) > bounds.max_rows
        or any(
            not isinstance(row, list)
            or len(row) != len(columns)
            or any(isinstance(cell, (list, dict)) for cell in row)
            for row in rows
        )
    ):
        raise ProtocolError("invalid SQL result shape")
    if "retrieval" in value:
        info = value["retrieval"]
        counts = ("hits", "evidence", "links", "hits_without_evidence")
        if (
            not isinstance(info, dict)
            or any(type(info.get(k)) is not int or not 0 <= info[k] < 2**64 for k in counts)
            or info["hits_without_evidence"] > info["hits"]
            or any(type(info.get(k)) is not bool for k in ("truncated", "degraded"))
        ):
            raise ProtocolError("invalid SQL retrieval receipt")
    return value


def _prepare_stream(
    config: ClientConfig,
    query: Mapping[str, Any],
    *,
    purpose: str | None,
    workspace: str | None,
    page_rows: int,
    execution: QueryPageExecution,
    max_pages: int,
    max_rows: int,
    max_stream_bytes: int | None,
    total_timeout: float | None,
) -> _PreparedStream:
    timeout = config.request_timeout if total_timeout is None else total_timeout
    validate_iterator_limits(
        page_rows=page_rows,
        max_pages=max_pages,
        max_rows=max_rows,
        total_timeout=timeout,
    )
    if timeout > config.request_timeout:
        raise InvalidRequestError("total_timeout cannot exceed the configured request timeout")
    stream_limit = config.max_response_bytes if max_stream_bytes is None else max_stream_bytes
    if isinstance(stream_limit, bool) or not 1 <= stream_limit <= MAX_MESSAGE_BYTES:
        raise InvalidRequestError(f"max_stream_bytes must be within 1..={MAX_MESSAGE_BYTES}")
    query_json = _encode_query(query)
    if len(query_json) > config.max_request_bytes:
        raise RequestTooLargeError(config.max_request_bytes)
    return _PreparedStream(
        request=query_pb2.StreamPagesRequest(
            query_json=query_json,
            page_rows=page_rows,
            execution=cast(Any, _execution(execution)),
        ),
        metadata=_metadata(config, purpose, workspace),
        timeout=timeout,
        max_pages=max_pages,
        max_rows=max_rows,
        max_stream_bytes=stream_limit,
        max_page_bytes=config.max_response_bytes,
    )


def _execution(value: QueryPageExecution) -> _ExecutionValue:
    values: dict[str, _ExecutionValue] = {
        "materialized": 1,
        "streaming": 2,
        "auto": 3,
    }
    try:
        return values[value]
    except (KeyError, TypeError):
        raise InvalidRequestError("execution must be materialized, streaming or auto") from None


def _encode_query(query: Mapping[str, Any]) -> bytes:
    if not isinstance(query, Mapping):
        raise InvalidRequestError("query must be a mapping")
    try:
        return json.dumps(
            query,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeError, RecursionError) as error:
        raise InvalidRequestError("query must be finite UTF-8 JSON") from error


def _context_value(name: str, value: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > _MAX_CONTEXT_BYTES
        or not value.isascii()
        or value.strip() != value
        or any(ord(character) < 0x20 or ord(character) == 0x7F for character in value)
    ):
        raise InvalidRequestError(f"{name} must be bounded canonical ASCII")
    return value


def _decode_page(page_json: bytes, maximum: int) -> QueryPage:
    return parse_query_page(_decode_json(page_json, maximum))


def _decode_json(page_json: bytes, maximum: int) -> Any:
    if len(page_json) > maximum:
        raise ResponseTooLargeError(maximum)
    try:
        value = json.loads(
            page_json.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_float=_finite_float,
            parse_constant=_reject_constant,
        )
        _validate_json_tree(value, maximum)
    except (UnicodeError, ValueError, RecursionError):
        raise ProtocolError("gRPC result is not bounded finite UTF-8 JSON") from None
    return value


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    output: dict[str, Any] = {}
    for key, value in pairs:
        if key in output:
            raise ValueError("duplicate JSON key")
        output[key] = value
    return output


def _finite_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError("non-finite JSON number")
    return parsed


def _reject_constant(_value: str) -> None:
    raise ValueError("non-finite JSON constant")


def _validate_json_tree(value: Any, maximum: int) -> None:
    maximum_nodes = min(1_000_000, max(1024, maximum // 2))
    pending: list[tuple[Any, int]] = [(value, 0)]
    nodes = 0
    while pending:
        item, depth = pending.pop()
        nodes += 1
        if nodes > maximum_nodes or depth > 64:
            raise ValueError("JSON structure exceeds its boundary")
        if isinstance(item, dict):
            for key, child in item.items():
                if any(0xD800 <= ord(character) <= 0xDFFF for character in key):
                    raise ValueError("invalid Unicode scalar")
                pending.append((child, depth + 1))
        elif isinstance(item, list):
            pending.extend((child, depth + 1) for child in item)
        elif isinstance(item, str) and any(
            0xD800 <= ord(character) <= 0xDFFF for character in item
        ):
            raise ValueError("invalid Unicode scalar")


def _limits(prepared: _PreparedStream) -> _StreamLimits:
    return _StreamLimits(
        max_pages=prepared.max_pages,
        max_rows=prepared.max_rows,
        max_stream_bytes=prepared.max_stream_bytes,
        max_page_bytes=prepared.max_page_bytes,
    )


def _target(config: ClientConfig) -> str:
    parsed = urlsplit(config.base_url)
    host = parsed.hostname
    if host is None:
        raise ConfigurationError("base URL must include a host")
    if ":" in host:
        host = f"[{host}]"
    return f"{host}:{parsed.port or 443}"


def _channel_credentials(config: ClientConfig) -> grpc.ChannelCredentials:
    root = (
        None
        if config.server_ca_file is None
        else _read_stable_bytes(config.server_ca_file, "server CA bundle", MAXIMUM_CA_BYTES)
    )
    certificate = None
    private_key = None
    if config.client_certificate_file is not None:
        if config.client_private_key_file is None:
            raise ConfigurationError(
                "client certificate and private key must be configured together"
            )
        certificate = _read_stable_bytes(
            config.client_certificate_file,
            "client certificate chain",
            MAXIMUM_CERTIFICATE_BYTES,
        )
        private_key = _read_stable_bytes(
            config.client_private_key_file,
            "client private key",
            MAXIMUM_PRIVATE_KEY_BYTES,
        )
    return grpc.ssl_channel_credentials(
        root_certificates=root,
        private_key=private_key,
        certificate_chain=certificate,
    )


def _channel_options(config: ClientConfig) -> tuple[tuple[str, int], ...]:
    return (
        ("grpc.max_send_message_length", config.max_request_bytes + _GRPC_ENVELOPE_BYTES),
        ("grpc.max_receive_message_length", config.max_response_bytes + _GRPC_ENVELOPE_BYTES),
        ("grpc.max_metadata_size", 32 * 1024),
        ("grpc.enable_retries", 0),
        ("grpc.enable_http_proxy", int(config.trust_env)),
        ("grpc.default_compression_algorithm", 0),
    )


def _mapped_rpc_error(error: grpc.RpcError) -> CogniviumError:
    status = error.code()
    if status is grpc.StatusCode.CANCELLED:
        return RequestCancelledError("gRPC query request was cancelled")
    if status is grpc.StatusCode.DEADLINE_EXCEEDED:
        return RequestTimeoutError("gRPC query request deadline expired")
    return GrpcServerError.from_rpc_error(cast(Any, error))


__all__ = [
    "AsyncGrpcPageStream",
    "AsyncGrpcQueryClient",
    "GrpcPageStream",
    "GrpcQueryClient",
]
