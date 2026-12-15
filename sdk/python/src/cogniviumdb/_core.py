from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from .config import ClientConfig
from .credentials import is_bearer_credential
from .endpoint import Endpoint
from .errors import (
    InvalidRequestError,
    ProtocolError,
    RequestTooLargeError,
    ResponseTooLargeError,
    ServerError,
)
from .models import ApiResponse, SemanticExport
from .transport import TransportRequest, TransportResponse

PROTOCOL_VERSION = "1"
PROTOCOL_VERSION_HEADER = "x-cognivium-protocol-version"
MAX_IDEMPOTENCY_KEY_BYTES = 512


@dataclass(frozen=True, repr=False)
class RequestOptions:
    idempotency_key: str | None = None
    timeout: float | None = None
    approval_bearer_token: str | None = None

    def __repr__(self) -> str:
        approval = None if self.approval_bearer_token is None else "[REDACTED]"
        return (
            "RequestOptions("
            f"idempotency_key={self.idempotency_key!r}, timeout={self.timeout!r}, "
            f"approval_bearer_token={approval!r})"
        )


def prepare_request(
    config: ClientConfig,
    endpoint: Endpoint,
    body: Mapping[str, Any] | None,
    options: RequestOptions,
) -> TransportRequest:
    _validate_options(config, endpoint, body is not None, options)
    encoded: bytes | None = None
    if body is not None:
        try:
            encoded = json.dumps(
                body,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            ).encode("utf-8")
        except (TypeError, ValueError, UnicodeError) as error:
            raise InvalidRequestError("request body is not finite JSON") from error
    return _prepared_request(config, endpoint, encoded, options)


def prepare_encoded_request(
    config: ClientConfig, endpoint: Endpoint, body: bytes, options: RequestOptions
) -> TransportRequest:
    """Private typed-codec port; all ordinary transport limits still apply."""
    _validate_options(config, endpoint, True, options)
    if not isinstance(body, bytes):
        raise InvalidRequestError("encoded body must be immutable bytes")
    return _prepared_request(config, endpoint, body, options)


def _prepared_request(
    config: ClientConfig, endpoint: Endpoint, encoded: bytes | None, options: RequestOptions
) -> TransportRequest:
    if encoded is not None and len(encoded) > config.max_request_bytes:
        raise RequestTooLargeError(config.max_request_bytes)
    headers = {
        "authorization": f"Bearer {config.bearer_token}",
        "accept": "application/json",
        PROTOCOL_VERSION_HEADER: PROTOCOL_VERSION,
        "user-agent": config.user_agent,
    }
    if encoded is not None:
        headers["content-type"] = "application/json"
    if options.idempotency_key is not None:
        headers["idempotency-key"] = options.idempotency_key
    if options.approval_bearer_token is not None:
        headers["x-cognivium-approval-authorization"] = f"Bearer {options.approval_bearer_token}"
    return TransportRequest(
        method=endpoint.method,
        url=config.base_url + endpoint.path_and_query,
        headers=headers,
        body=encoded,
        timeout=config.request_timeout if options.timeout is None else options.timeout,
        max_response_bytes=response_limit(config, endpoint),
    )


def decode_response(
    config: ClientConfig,
    endpoint: Endpoint,
    response: TransportResponse,
    *,
    decode_success: Callable[[bytes], Any] | None = None,
) -> ApiResponse | SemanticExport:
    maximum = response_limit(config, endpoint)
    if len(response.body) > maximum:
        raise ResponseTooLargeError(maximum)
    headers = {key.lower(): value for key, value in response.headers.items()}
    version = headers.get(PROTOCOL_VERSION_HEADER)
    if version != PROTOCOL_VERSION:
        raise ProtocolError(f"unsupported or missing response protocol version {version!r}")
    trace_id = headers.get("x-request-id")
    if not 200 <= response.status < 300:
        _raise_server_error(response.status, headers, response.body)
    if endpoint.response == "bytes":
        return _decode_export(response.status, version, trace_id, headers, response.body)
    if _media_type(headers.get("content-type")) != "application/json":
        raise ProtocolError("JSON endpoint response is not application/json")
    value = (
        decode_success(response.body)
        if decode_success is not None
        else _decode_json(response.body, "success response")
    )
    return ApiResponse(response.status, version, trace_id, value, response.body)


def response_limit(config: ClientConfig, endpoint: Endpoint) -> int:
    cap = endpoint.max_response_bytes
    if cap is None:
        return config.max_response_bytes
    if isinstance(cap, bool) or not isinstance(cap, int) or cap <= 0:
        raise InvalidRequestError("invalid endpoint response bound")
    return min(config.max_response_bytes, cap)


def _validate_options(
    config: ClientConfig,
    endpoint: Endpoint,
    has_body: bool,
    options: RequestOptions,
) -> None:
    if endpoint.body == "required" and not has_body:
        raise InvalidRequestError("this endpoint requires a JSON body")
    if endpoint.body == "forbidden" and has_body:
        raise InvalidRequestError("this endpoint does not accept a body")
    key = options.idempotency_key
    if endpoint.requires_idempotency and key is None:
        raise InvalidRequestError("this endpoint requires an idempotency key")
    if not endpoint.requires_idempotency and key is not None:
        raise InvalidRequestError("idempotency key is not accepted by this endpoint")
    if key is not None:
        _validate_ascii_header("idempotency key", key, 1, MAX_IDEMPOTENCY_KEY_BYTES)
    approval = options.approval_bearer_token
    if endpoint.requires_approval and approval is None:
        raise InvalidRequestError("this endpoint requires an approval bearer token")
    if not endpoint.requires_approval and approval is not None:
        raise InvalidRequestError("approval bearer token is not accepted by this endpoint")
    if approval is not None and not is_bearer_credential(approval):
        raise InvalidRequestError(
            "approval bearer token must be within 8..=16384 bytes and use the portable alphabet"
        )
    timeout = options.timeout
    if timeout is not None and (
        not math.isfinite(timeout) or timeout <= 0 or timeout > config.request_timeout
    ):
        raise InvalidRequestError("request timeout must be positive and no greater than configured")


def _validate_ascii_header(name: str, value: str, minimum: int, maximum: int) -> None:
    try:
        encoded = value.encode("ascii")
    except UnicodeEncodeError:
        raise InvalidRequestError(f"{name} must contain printable ASCII only") from None
    invalid_byte = any(byte < 0x20 or byte == 0x7F for byte in encoded)
    if not minimum <= len(encoded) <= maximum or invalid_byte:
        raise InvalidRequestError(
            f"{name} must be within {minimum}..={maximum} bytes without controls"
        )


def _raise_server_error(status: int, headers: Mapping[str, str], body: bytes) -> None:
    if _media_type(headers.get("content-type")) != "application/json":
        raise ProtocolError(f"HTTP {status} error response is not application/json")
    value = _decode_json(body, f"HTTP {status} error response")
    if not isinstance(value, dict):
        raise ProtocolError(f"HTTP {status} error response is not an object")
    code = value.get("code")
    retryable = value.get("retryable")
    message = value.get("message")
    trace_id = value.get("trace_id")
    details = value.get("details", {})
    if (
        not isinstance(code, str)
        or not code
        or not isinstance(retryable, bool)
        or not isinstance(message, str)
        or not message
        or not isinstance(trace_id, str)
        or not trace_id
        or not isinstance(details, dict)
        or any(
            not isinstance(key, str) or not isinstance(item, str) for key, item in details.items()
        )
    ):
        raise ProtocolError(f"HTTP {status} response has an invalid error envelope")
    raise ServerError(status, code, retryable, message, trace_id, details, value, body)


def _decode_json(body: bytes, context: str) -> Any:
    try:
        return json.loads(body.decode("utf-8"), parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        raise ProtocolError(f"{context} is not valid UTF-8 JSON") from error


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON constant {value}")


def _decode_export(
    status: int,
    version: str,
    trace_id: str | None,
    headers: Mapping[str, str],
    body: bytes,
) -> SemanticExport:
    media_type = _media_type(headers.get("content-type"))
    if media_type not in ("application/ld+json", "application/n-quads"):
        raise ProtocolError("semantic export has an unsupported media type")
    declared = _required_non_negative_int(headers, "content-length")
    if declared != len(body):
        raise ProtocolError("semantic export content-length does not match the body")
    return SemanticExport(
        status=status,
        protocol_version=version,
        trace_id=trace_id,
        media_type=media_type,
        content=body,
        profile=_required_header(headers, "x-cognivium-export-profile"),
        dataset_digest=_required_header(headers, "x-cognivium-dataset-digest"),
        content_digest=_required_header(headers, "x-cognivium-content-digest"),
        context_hash=_required_header(headers, "x-cognivium-context-hash"),
        document_version=_required_non_negative_int(headers, "x-cognivium-document-version"),
        snapshot_seq=_required_non_negative_int(headers, "x-cognivium-snapshot-seq"),
        context_generation=_required_non_negative_int(headers, "x-cognivium-context-generation"),
        headers=headers,
    )


def _required_header(headers: Mapping[str, str], name: str) -> str:
    value = headers.get(name)
    if value is None or not value or any(ord(character) < 0x20 for character in value):
        raise ProtocolError(f"semantic export omitted or malformed {name}")
    return value


def _required_non_negative_int(headers: Mapping[str, str], name: str) -> int:
    value = _required_header(headers, name)
    if not value.isascii() or not value.isdecimal():
        raise ProtocolError(f"semantic export {name} is not a non-negative integer")
    return int(value, 10)


def _media_type(value: str | None) -> str | None:
    if value is None:
        return None
    return value.split(";", 1)[0].strip().lower()
