from __future__ import annotations

import ipaddress
import os
import ssl
import stat
from dataclasses import dataclass
from urllib.parse import urlsplit

from .errors import ConfigurationError

MAXIMUM_CA_BYTES = 4 * 1024 * 1024
MAXIMUM_CERTIFICATE_BYTES = 1024 * 1024
MAXIMUM_PRIVATE_KEY_BYTES = 64 * 1024


@dataclass(frozen=True, repr=False)
class TlsFiles:
    server_ca_file: str | None = None
    client_certificate_file: str | None = None
    client_private_key_file: str | None = None
    server_name: str | None = None

    @property
    def configured(self) -> bool:
        return any(
            value is not None
            for value in (
                self.server_ca_file,
                self.client_certificate_file,
                self.client_private_key_file,
                self.server_name,
            )
        )

    def __repr__(self) -> str:
        return (
            "TlsFiles("
            f"server_ca_file={_configured(self.server_ca_file)}, "
            f"client_certificate_file={_configured(self.client_certificate_file)}, "
            f"client_private_key_file={_configured(self.client_private_key_file)}, "
            f"server_name={_configured(self.server_name)})"
        )


FileIdentity = tuple[int, int, int, int, int]


def build_configured_context(base_url: str, files: TlsFiles) -> ssl.SSLContext | None:
    if not files.configured:
        return None
    parsed = urlsplit(base_url)
    if parsed.scheme != "https":
        raise ConfigurationError("TLS material is only valid for an HTTPS base URL")
    if files.server_name is None:
        raise ConfigurationError("server_name is required when TLS material is configured")
    _validate_server_name(files.server_name, parsed.hostname)
    if (files.client_certificate_file is None) != (files.client_private_key_file is None):
        raise ConfigurationError("client certificate and private key must be configured together")

    if files.server_ca_file is None:
        context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    else:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = True
        context.verify_mode = ssl.CERT_REQUIRED
        identity = _read_stable(files.server_ca_file, "server CA bundle", MAXIMUM_CA_BYTES)
        try:
            context.load_verify_locations(cafile=files.server_ca_file)
        except (OSError, ssl.SSLError):
            raise ConfigurationError("server CA bundle is invalid") from None
        _require_same_identity(files.server_ca_file, identity, MAXIMUM_CA_BYTES, "server CA bundle")

    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.maximum_version = ssl.TLSVersion.TLSv1_3
    if files.client_certificate_file is not None:
        private_key_file = files.client_private_key_file
        if private_key_file is None:
            raise ConfigurationError(
                "client certificate and private key must be configured together"
            )
        certificate_identity = _read_stable(
            files.client_certificate_file,
            "client certificate chain",
            MAXIMUM_CERTIFICATE_BYTES,
        )
        key_identity = _read_stable(
            private_key_file,
            "client private key",
            MAXIMUM_PRIVATE_KEY_BYTES,
        )
        try:
            context.load_cert_chain(
                certfile=files.client_certificate_file,
                keyfile=private_key_file,
            )
        except (OSError, ssl.SSLError):
            raise ConfigurationError("client certificate and private key are invalid") from None
        _require_same_identity(
            files.client_certificate_file,
            certificate_identity,
            MAXIMUM_CERTIFICATE_BYTES,
            "client certificate chain",
        )
        _require_same_identity(
            private_key_file,
            key_identity,
            MAXIMUM_PRIVATE_KEY_BYTES,
            "client private key",
        )
    return context


def default_context() -> ssl.SSLContext:
    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.maximum_version = ssl.TLSVersion.TLSv1_3
    return context


def _read_stable(path: str, label: str, maximum: int) -> FileIdentity:
    _, identity = _read_stable_material(path, label, maximum)
    return identity


def _read_stable_bytes(path: str, label: str, maximum: int) -> bytes:
    material, _ = _read_stable_material(path, label, maximum)
    return material


def _read_stable_material(path: str, label: str, maximum: int) -> tuple[bytes, FileIdentity]:
    _validate_path(path, label)
    before = _lstat_identity(path, label, maximum)
    flags = os.O_RDONLY
    flags |= getattr(os, "O_CLOEXEC", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError:
        raise ConfigurationError(f"{label} could not be opened safely") from None
    try:
        opened = _stat_identity(os.fstat(descriptor), label, maximum)
        if opened != before:
            raise ConfigurationError(f"{label} identity changed during the read")
        remaining = maximum + 1
        total = 0
        chunks: list[bytes] = []
        while remaining > 0:
            try:
                chunk = os.read(descriptor, min(64 * 1024, remaining))
            except OSError:
                raise ConfigurationError(f"{label} could not be read") from None
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            remaining -= len(chunk)
        if total == 0:
            raise ConfigurationError(f"{label} is empty")
        if total > maximum:
            raise ConfigurationError(f"{label} exceeds its byte boundary")
        after = _stat_identity(os.fstat(descriptor), label, maximum)
    finally:
        os.close(descriptor)
    named_after = _lstat_identity(path, label, maximum)
    if before != after or before != named_after:
        raise ConfigurationError(f"{label} identity changed during the read")
    return b"".join(chunks), before


def _require_same_identity(path: str, expected: FileIdentity, maximum: int, label: str) -> None:
    if _lstat_identity(path, label, maximum) != expected:
        raise ConfigurationError(f"{label} identity changed during TLS context construction")


def _validate_path(path: str, label: str) -> None:
    if not isinstance(path, str) or not os.path.isabs(path) or "\x00" in path:
        raise ConfigurationError(f"{label} path must be absolute UTF-8")
    try:
        path.encode("utf-8", "strict")
    except UnicodeEncodeError:
        raise ConfigurationError(f"{label} path must be absolute UTF-8") from None


def _lstat_identity(path: str, label: str, maximum: int) -> FileIdentity:
    try:
        value = os.lstat(path)
    except OSError:
        raise ConfigurationError(f"{label} metadata is unavailable") from None
    return _stat_identity(value, label, maximum)


def _stat_identity(value: os.stat_result, label: str, maximum: int) -> FileIdentity:
    if not stat.S_ISREG(value.st_mode):
        raise ConfigurationError(f"{label} must be a non-symlink regular file")
    if value.st_size <= 0:
        raise ConfigurationError(f"{label} is empty")
    if value.st_size > maximum:
        raise ConfigurationError(f"{label} exceeds its byte boundary")
    if os.name == "posix" and stat.S_IMODE(value.st_mode) not in (0o400, 0o600):
        raise ConfigurationError(f"{label} permissions are not private")
    return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)


def _validate_server_name(server_name: str, url_host: str | None) -> None:
    if (
        not server_name
        or len(server_name.encode("utf-8")) > 253
        or not server_name.isascii()
        or server_name.endswith(".")
        or "*" in server_name
        or any(character.isspace() or ord(character) < 0x20 for character in server_name)
    ):
        raise ConfigurationError("server_name is not canonical")
    try:
        canonical = str(ipaddress.ip_address(server_name))
    except ValueError:
        labels = server_name.split(".")
        if any(
            not label
            or len(label) > 63
            or label.startswith("-")
            or label.endswith("-")
            or not all(character.isalnum() or character == "-" for character in label)
            for label in labels
        ):
            raise ConfigurationError("server_name is not canonical") from None
        canonical = server_name.lower()
    if url_host is None:
        raise ConfigurationError("base URL must include a host")
    try:
        canonical_host = str(ipaddress.ip_address(url_host))
    except ValueError:
        canonical_host = url_host.lower()
    if server_name != canonical or canonical != canonical_host:
        raise ConfigurationError("server_name must exactly match the canonical base URL host")


def _configured(value: object | None) -> str:
    return "[CONFIGURED]" if value is not None else "None"
