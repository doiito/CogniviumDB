from __future__ import annotations

import ipaddress
import math
import os
import ssl
from collections.abc import Mapping
from dataclasses import dataclass, field
from urllib.parse import SplitResult, urlsplit, urlunsplit

from .credentials import is_bearer_credential
from .errors import ConfigurationError
from .tls import TlsFiles, build_configured_context

DEFAULT_CONNECT_TIMEOUT = 5.0
DEFAULT_REQUEST_TIMEOUT = 30.0
DEFAULT_MAX_REQUEST_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_MESSAGE_BYTES = 256 * 1024 * 1024
MAX_TIMEOUT_SECONDS = 300.0


@dataclass(frozen=True, repr=False)
class ClientConfig:
    base_url: str
    bearer_token: str
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT
    max_request_bytes: int = DEFAULT_MAX_REQUEST_BYTES
    max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES
    user_agent: str = "cognivium-python/0.1.0"
    allow_insecure_loopback: bool = False
    trust_env: bool = False
    server_ca_file: str | None = None
    client_certificate_file: str | None = None
    client_private_key_file: str | None = None
    server_name: str | None = None
    _tls_context: ssl.SSLContext | None = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        normalized = _validate_origin(self.base_url, self.allow_insecure_loopback)
        _validate_timeout("connect_timeout", self.connect_timeout)
        _validate_timeout("request_timeout", self.request_timeout)
        _validate_limit("max_request_bytes", self.max_request_bytes)
        _validate_limit("max_response_bytes", self.max_response_bytes)
        if not is_bearer_credential(self.bearer_token):
            raise ConfigurationError(
                "bearer token must be 8..=16384 bytes from the portable credential alphabet"
            )
        _validate_header("user agent", self.user_agent, 1, 256)
        object.__setattr__(self, "base_url", normalized)
        tls_context = build_configured_context(
            normalized,
            TlsFiles(
                server_ca_file=self.server_ca_file,
                client_certificate_file=self.client_certificate_file,
                client_private_key_file=self.client_private_key_file,
                server_name=self.server_name,
            ),
        )
        object.__setattr__(self, "_tls_context", tls_context)

    @property
    def tls_configured(self) -> bool:
        return self._tls_context is not None

    def __repr__(self) -> str:
        return (
            "ClientConfig("
            f"base_url={self.base_url!r}, bearer_token='[REDACTED]', "
            f"connect_timeout={self.connect_timeout!r}, "
            f"request_timeout={self.request_timeout!r}, "
            f"max_request_bytes={self.max_request_bytes!r}, "
            f"max_response_bytes={self.max_response_bytes!r}, "
            f"user_agent={self.user_agent!r}, "
            f"allow_insecure_loopback={self.allow_insecure_loopback!r}, "
            f"trust_env={self.trust_env!r}, "
            f"server_ca_file={_configured(self.server_ca_file)}, "
            f"client_certificate_file={_configured(self.client_certificate_file)}, "
            f"client_private_key_file={_configured(self.client_private_key_file)}, "
            f"server_name={_configured(self.server_name)})"
        )

    @classmethod
    def from_env(
        cls,
        *,
        base_url_variable: str = "COGNIVIUM_BASE_URL",
        token_variable: str = "COGNIVIUM_API_KEY",
        environ: Mapping[str, str] | None = None,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
        max_request_bytes: int = DEFAULT_MAX_REQUEST_BYTES,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
        user_agent: str = "cognivium-python/0.1.0",
        allow_insecure_loopback: bool = False,
        trust_env: bool = False,
        server_ca_variable: str = "COGNIVIUM_SERVER_CA_FILE",
        client_certificate_variable: str = "COGNIVIUM_CLIENT_CERTIFICATE_FILE",
        client_private_key_variable: str = "COGNIVIUM_CLIENT_PRIVATE_KEY_FILE",
        server_name_variable: str = "COGNIVIUM_SERVER_NAME",
    ) -> ClientConfig:
        source = os.environ if environ is None else environ
        try:
            base_url = source[base_url_variable]
            token = source[token_variable]
        except KeyError as error:
            raise ConfigurationError(f"missing environment variable {error.args[0]!r}") from None
        return cls(
            base_url=base_url,
            bearer_token=token,
            connect_timeout=connect_timeout,
            request_timeout=request_timeout,
            max_request_bytes=max_request_bytes,
            max_response_bytes=max_response_bytes,
            user_agent=user_agent,
            allow_insecure_loopback=allow_insecure_loopback,
            trust_env=trust_env,
            server_ca_file=source.get(server_ca_variable),
            client_certificate_file=source.get(client_certificate_variable),
            client_private_key_file=source.get(client_private_key_variable),
            server_name=source.get(server_name_variable),
        )


def _configured(value: object | None) -> str:
    return "'[CONFIGURED]'" if value is not None else "None"


def _validate_origin(value: str, allow_insecure_loopback: bool) -> str:
    if not value or any(ord(character) < 0x20 or ord(character) == 0x7F for character in value):
        raise ConfigurationError("base URL must not contain control characters")
    try:
        parsed = urlsplit(value)
        _ = parsed.port
    except ValueError as error:
        raise ConfigurationError(f"invalid base URL: {error}") from None
    if (
        not parsed.scheme
        or not parsed.netloc
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path not in ("", "/")
        or parsed.query
        or parsed.fragment
        or "?" in value
        or "#" in value
    ):
        raise ConfigurationError(
            "base URL must be an absolute origin without user-info, path, query or fragment"
        )
    host = parsed.hostname
    secure = parsed.scheme == "https"
    insecure_loopback = parsed.scheme == "http" and allow_insecure_loopback and _is_loopback(host)
    if not secure and not insecure_loopback:
        raise ConfigurationError("HTTPS is required unless insecure loopback is explicitly enabled")
    if host is None:
        raise ConfigurationError("base URL must include a host")
    normalized = SplitResult(parsed.scheme, parsed.netloc, "", "", "")
    return urlunsplit(normalized)


def _is_loopback(host: str | None) -> bool:
    if host is None:
        return False
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _validate_timeout(name: str, value: float) -> None:
    if not math.isfinite(value) or value <= 0 or value > MAX_TIMEOUT_SECONDS:
        raise ConfigurationError(f"{name} must be finite and within 0..={MAX_TIMEOUT_SECONDS}")


def _validate_limit(name: str, value: int) -> None:
    if isinstance(value, bool) or value <= 0 or value > MAX_MESSAGE_BYTES:
        raise ConfigurationError(f"{name} must be within 1..={MAX_MESSAGE_BYTES}")


def _validate_header(name: str, value: str, minimum: int, maximum: int) -> None:
    try:
        encoded = value.encode("ascii")
    except UnicodeEncodeError:
        raise ConfigurationError(f"{name} must contain printable ASCII only") from None
    invalid_byte = any(byte < 0x20 or byte == 0x7F for byte in encoded)
    if not minimum <= len(encoded) <= maximum or invalid_byte:
        raise ConfigurationError(
            f"{name} length must be within {minimum}..={maximum} bytes without controls"
        )
