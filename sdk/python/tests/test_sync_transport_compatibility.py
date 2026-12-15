from __future__ import annotations

import time
from collections.abc import Iterator

import httpcore
import httpx
import pytest
from httpx import _utils

from cogniviumdb import _http_proxy
from cogniviumdb._httpcore_transport import _ResponseStream, _transport_errors
from cogniviumdb._sync_deadline import DeadlineWatchdog, network_deadline


@pytest.mark.parametrize(
    "settings",
    [
        {},
        {"http": "user:password@localhost:8800"},
        {"https": "https://localhost:8801", "all": "localhost:8802"},
        {"http": "localhost:8800", "no": "*"},
        {"no": "localhost,LOCALHOST,127.0.0.1,127.0.0.1:8080,::1"},
        {"no": ".example.com,example.com,example.com:8443"},
        {"no": "192.168.0.0/16,fe80::1,fe80::/32,[::1]"},
        {"no": "https://host:8080,, http://another"},
    ],
)
def test_public_mount_routes_match_existing_environment_proxy_semantics(
    monkeypatch: pytest.MonkeyPatch, settings: dict[str, str]
) -> None:
    monkeypatch.setattr(_utils, "getproxies", lambda: settings)
    monkeypatch.setattr(_http_proxy, "getproxies", lambda: settings)
    assert _http_proxy.environment_proxy_routes() == _utils.get_environment_proxies()


@pytest.mark.parametrize(
    "kind",
    [
        "PoolTimeout",
        "ConnectTimeout",
        "ReadTimeout",
        "WriteTimeout",
        "ConnectError",
        "ReadError",
        "WriteError",
        "ProxyError",
        "LocalProtocolError",
        "RemoteProtocolError",
        "UnsupportedProtocol",
    ],
)
def test_httpcore_precise_error_classes_are_preserved(kind: str) -> None:
    original = getattr(httpcore, kind)
    mapped = getattr(httpx, kind)
    with pytest.raises(mapped), _transport_errors():
        raise original("controlled network error")


def test_automatic_body_close_unregisters_deadline_before_pool_can_reuse_socket() -> None:
    watchdog = DeadlineWatchdog()
    with network_deadline(time.monotonic() + 1, watchdog) as scope:

        class Body:
            closed = False

            def __iter__(self) -> Iterator[bytes]:
                yield b"{}"

            def close(self) -> None:
                assert not scope.active, "pool release raced a stale request monitor"
                self.closed = True

        body = Body()
        response = httpx.Response(200, stream=_ResponseStream(httpcore.Response(200, content=body)))
        assert response.read() == b"{}"
        assert response.is_closed and body.closed
    watchdog.close()
