"""Invoked by the source-bound Rust daemon process fixture; never a mock."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    RetentionGenerationsRequest,
    ServerError,
)


def config(base: str, key: str = "read-key") -> ClientConfig:
    return ClientConfig(base, key, allow_insecure_loopback=True, request_timeout=5)


def before(base: str) -> dict[str, str]:
    with Client(config(base)) as client:
        page = client.retention_generations(RetentionGenerationsRequest(limit=1))
        assert page.revision == 3 and page.rows[0].generation == 1 and page.continuation
        next_page = client.retention_generations(
            RetentionGenerationsRequest(continuation=page.continuation)
        )
        assert [row.generation for row in next_page.rows] == [2, 3]
        assert next_page.continuation is None
        assert client.retention_generation(3).generation == 3
        assert client.retention_health().total_generations == 3
        empty = client.retention_generations(
            RetentionGenerationsRequest(state="retired", maximum_examined=1)
        )
        assert empty.rows == () and empty.examined == 1 and empty.continuation
        token = page.continuation
    with Client(config(base, "tenant-owner")) as denied:
        try:
            denied.retention_health()
        except ServerError as error:
            assert error.status == 403 and error.code == "FORBIDDEN"
        else:
            raise AssertionError("tenant authorization was bypassed")

    async def run() -> str:
        async with AsyncClient(config(base)) as client:
            page = await client.retention_generations(RetentionGenerationsRequest(limit=1))
            assert page.revision == 3 and page.rows[0].generation == 1 and page.continuation
            next_page = await client.retention_generations(
                RetentionGenerationsRequest(continuation=page.continuation)
            )
            assert [row.generation for row in next_page.rows] == [
                2,
                3,
            ] and next_page.continuation is None
            assert (await client.retention_generation(3)).generation == 3
            assert (await client.retention_health()).catalog_revision == 3
            empty = await client.retention_generations(
                RetentionGenerationsRequest(state="retired", maximum_examined=1)
            )
            assert empty.rows == () and empty.continuation
            token = page.continuation
        async with AsyncClient(config(base, "tenant-owner")) as denied:
            try:
                await denied.retention_health()
            except ServerError as error:
                assert error.status == 403
            else:
                raise AssertionError("async authorization was bypassed")
        return token

    return {"sync": token, "async": asyncio.run(run())}


def after(base: str, tokens: dict[str, str]) -> None:
    with Client(config(base)) as client:
        try:
            client.retention_generations(RetentionGenerationsRequest(continuation=tokens["sync"]))
        except ServerError as error:
            assert (
                error.status == 409
                and error.code == "RETENTION_CATALOG_CURSOR"
                and not error.retryable
            )
        else:
            raise AssertionError("prior process cursor accepted")
        assert client.retention_health().catalog_revision == 3

    async def run() -> None:
        async with AsyncClient(config(base)) as client:
            try:
                await client.retention_generations(
                    RetentionGenerationsRequest(continuation=tokens["async"])
                )
            except ServerError as error:
                assert (
                    error.status == 409
                    and error.code == "RETENTION_CATALOG_CURSOR"
                    and not error.retryable
                )
            else:
                raise AssertionError("async prior process cursor accepted")
            assert (await client.retention_health()).catalog_revision == 3

    asyncio.run(run())


def main() -> None:
    phase, base, filename = sys.argv[1:]
    path = Path(filename)
    if phase == "before":
        with path.open("x") as stream:
            json.dump(before(base), stream)
    elif phase == "after":
        after(base, json.loads(path.read_text()))
    else:
        raise ValueError("unknown phase")
    print(f"ACTUAL PYTHON sync+async RETENTION {phase} PASS")


if __name__ == "__main__":
    main()
