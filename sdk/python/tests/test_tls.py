from __future__ import annotations

import os
import ssl
from pathlib import Path

import pytest

from cogniviumdb import AsyncClient, Client, ClientConfig, ConfigurationError
from cogniviumdb.tls import _read_stable_bytes


def _private_file(directory: Path, name: str, contents: bytes) -> str:
    path = directory / name
    path.write_bytes(contents)
    path.chmod(0o600)
    return str(path)


def _system_ca() -> bytes:
    path = ssl.get_default_verify_paths().cafile
    if path is None:
        pytest.skip("the Python runtime has no default CA bundle")
    return Path(path).read_bytes()


def test_explicit_ca_builds_a_tls13_only_redacted_snapshot(tmp_path: Path) -> None:
    ca = _private_file(tmp_path, "ca.pem", _system_ca())
    config = ClientConfig(
        "https://localhost:8443",
        "secret-token",
        server_ca_file=ca,
        server_name="localhost",
    )
    assert config.tls_configured
    assert config._tls_context is not None
    assert config._tls_context.minimum_version is ssl.TLSVersion.TLSv1_3
    assert config._tls_context.maximum_version is ssl.TLSVersion.TLSv1_3
    rendered = repr(config)
    assert ca not in rendered
    assert "[CONFIGURED]" in rendered


def test_tls_options_fail_closed_before_transport(tmp_path: Path) -> None:
    ca = _private_file(tmp_path, "ca.pem", _system_ca())
    cases = [
        {"server_ca_file": ca},
        {"server_ca_file": ca, "server_name": "LOCALHOST"},
        {"server_ca_file": ca, "server_name": "wrong.example"},
        {"client_certificate_file": ca, "server_name": "localhost"},
    ]
    for options in cases:
        with pytest.raises(ConfigurationError):
            ClientConfig("https://localhost:8443", "secret-token", **options)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError):
        ClientConfig(
            "http://localhost:8080",
            "secret-token",
            allow_insecure_loopback=True,
            server_ca_file=ca,
            server_name="localhost",
        )


@pytest.mark.skipif(os.name != "posix", reason="Unix permission contract")
def test_tls_files_reject_symlinks_wide_modes_and_echo_free_errors(tmp_path: Path) -> None:
    ca = _private_file(tmp_path, "ca.pem", _system_ca())
    linked = tmp_path / "linked.pem"
    linked.symlink_to(ca)
    for path in (str(linked), ca):
        if path == ca:
            Path(ca).chmod(0o644)
        with pytest.raises(ConfigurationError) as caught:
            ClientConfig(
                "https://localhost",
                "secret-token",
                server_ca_file=path,
                server_name="localhost",
            )
        assert path not in str(caught.value)


def test_custom_transports_cannot_silently_ignore_tls_material(tmp_path: Path) -> None:
    ca = _private_file(tmp_path, "ca.pem", _system_ca())
    config = ClientConfig(
        "https://localhost",
        "secret-token",
        server_ca_file=ca,
        server_name="localhost",
    )
    with pytest.raises(ConfigurationError):
        Client(config, transport=object())  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError):
        AsyncClient(config, transport=object())  # type: ignore[arg-type]


def test_stable_private_read_returns_the_validated_immutable_bytes(tmp_path: Path) -> None:
    material = tmp_path / "client.pem"
    material.write_bytes(b"private-material")
    material.chmod(0o600)

    value = _read_stable_bytes(str(material), "client material", 64)

    assert value == b"private-material"
