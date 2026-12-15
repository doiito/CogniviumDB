from __future__ import annotations

import asyncio
import json
import os
import stat
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from cogniviumdb import ClientConfig, GrpcServerError
from cogniviumdb.grpc_query import AsyncGrpcQueryClient, GrpcQueryClient

MAXIMUM_SCENARIO_BYTES = 16 * 1024
QUERY = {
    "cypher": "MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 4",
    "deadline_ms": 30_000,
}


def _scenario(path_text: str) -> dict[str, Any]:
    path = Path(path_text)
    if not path.is_absolute() or path.is_symlink():
        raise ValueError("scenario path is not an absolute regular file")
    metadata = path.stat()
    if (
        not stat.S_ISREG(metadata.st_mode)
        or stat.S_IMODE(metadata.st_mode) not in (0o400, 0o600)
        or not 0 < metadata.st_size <= MAXIMUM_SCENARIO_BYTES
    ):
        raise ValueError("scenario metadata is invalid")
    body = path.read_bytes()
    if len(body) != metadata.st_size or path.stat().st_ino != metadata.st_ino:
        raise ValueError("scenario changed during read")
    value = json.loads(body)
    if not isinstance(value, dict) or set(value) != {
        "base_url",
        "bearer_token",
        "client_identity_file",
        "expected_statuses",
        "mode",
        "server_ca_file",
    }:
        raise ValueError("scenario shape is invalid")
    return value


def _config(scenario: dict[str, Any]) -> ClientConfig:
    base_url = scenario["base_url"]
    token = scenario["bearer_token"]
    ca_file = scenario["server_ca_file"]
    identity_file = scenario["client_identity_file"]
    if not all(isinstance(value, str) for value in (base_url, token, ca_file, identity_file)):
        raise ValueError("scenario strings are invalid")
    return ClientConfig(
        base_url=base_url,
        bearer_token=token,
        connect_timeout=3.0,
        request_timeout=10.0,
        server_ca_file=ca_file,
        client_certificate_file=identity_file,
        client_private_key_file=identity_file,
        server_name="localhost",
    )


def _expected(scenario: dict[str, Any]) -> frozenset[str]:
    value = scenario["expected_statuses"]
    if not isinstance(value, list) or not value or any(not isinstance(item, str) for item in value):
        raise ValueError("expected statuses are invalid")
    return frozenset(value)


def _ids(pages: Sequence[object]) -> list[str]:
    output: list[str] = []
    for page in pages:
        rows = getattr(page, "rows", None)
        if not isinstance(rows, list):
            raise ValueError("page rows are invalid")
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("id"), str):
                raise ValueError("query row is invalid")
            output.append(row["id"])
    output.sort()
    return output


def _sync_positive(config: ClientConfig) -> None:
    with (
        GrpcQueryClient(config) as client,
        client.stream_pages(
            QUERY,
            purpose="research",
            workspace="space-a",
            page_rows=1,
            execution="materialized",
        ) as stream,
    ):
        pages = list(stream)
    if _ids(pages) != ["resource-a", "resource-b", "resource-c"]:
        raise ValueError("sync consumer returned unexpected rows")


async def _async_positive(config: ClientConfig) -> None:
    pages: list[object] = []
    async with (
        AsyncGrpcQueryClient(config) as client,
        client.stream_pages(
            QUERY,
            purpose="research",
            workspace="space-a",
            page_rows=1,
            execution="auto",
        ) as stream,
    ):
        async for page in stream:
            pages.append(page)
    if _ids(pages) != ["resource-a", "resource-b", "resource-c"]:
        raise ValueError("async consumer returned unexpected rows")


def _sync_cancel(config: ClientConfig) -> None:
    with GrpcQueryClient(config) as client:
        stream = client.stream_pages(
            QUERY,
            purpose="research",
            workspace="space-a",
            page_rows=1,
        )
        first = next(stream)
        stream.close()
    if _ids([first]) != ["resource-a"]:
        raise ValueError("sync cancellation did not receive the first page")


async def _async_cancel(config: ClientConfig) -> None:
    async with AsyncGrpcQueryClient(config) as client:
        stream = client.stream_pages(
            QUERY,
            purpose="research",
            workspace="space-a",
            page_rows=1,
        )
        first = await stream.__anext__()
        await stream.aclose()
    if _ids([first]) != ["resource-a"]:
        raise ValueError("async cancellation did not receive the first page")


def _reject(config: ClientConfig, expected: frozenset[str]) -> None:
    pages = 0
    try:
        with (
            GrpcQueryClient(config) as client,
            client.stream_pages(
                QUERY,
                purpose="research",
                workspace="space-a",
                page_rows=1,
            ) as stream,
        ):
            for _page in stream:
                pages += 1
    except GrpcServerError as error:
        if pages != 0 or error.status not in expected:
            raise ValueError("rejected stream violated its status or DATA boundary") from None
        return
    raise ValueError("rejected stream completed without an error")


def main() -> int:
    try:
        if len(sys.argv) != 2:
            raise ValueError("expected one scenario path")
        scenario = _scenario(sys.argv[1])
        mode = scenario["mode"]
        if not isinstance(mode, str):
            raise ValueError("scenario mode is invalid")
        config = _config(scenario)
        if mode == "sync-positive":
            _sync_positive(config)
        elif mode == "async-positive":
            asyncio.run(_async_positive(config))
        elif mode == "sync-cancel":
            _sync_cancel(config)
        elif mode == "async-cancel":
            asyncio.run(_async_cancel(config))
        elif mode == "reject":
            _reject(config, _expected(scenario))
        else:
            raise ValueError("scenario mode is unsupported")
        print(f"PYTHON GRPC LIVE PASS: {mode}")
        return 0
    except Exception as error:
        print(f"PYTHON GRPC LIVE FAIL: {type(error).__name__}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    os.environ.pop("http_proxy", None)
    os.environ.pop("https_proxy", None)
    os.environ.pop("HTTP_PROXY", None)
    os.environ.pop("HTTPS_PROXY", None)
    raise SystemExit(main())
