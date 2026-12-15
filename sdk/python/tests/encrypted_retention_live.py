"""Existing sync/async clients against the real encrypted HTTP owner."""

from __future__ import annotations

import asyncio
import json
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    RetentionBuildRequest,
    RetentionRegisterRequest,
    ServerError,
)

REGISTER = RetentionRegisterRequest("retention.paged", '{"version":1}')
BUILD = RetentionBuildRequest(deadline_ms=30000)
SHORT = RetentionBuildRequest(deadline_ms=30000, maximum_metadata_operations=1)


def config(base: str, token: str = "retention-admin") -> ClientConfig:
    return ClientConfig(base, token, allow_insecure_loopback=True, request_timeout=5)


def check(error: ServerError) -> None:
    progress = error.retention_build_progress()
    assert error.code == "IO_OPERATION_LIMIT" and progress and progress.io
    assert progress.io.metadata_operations == 1


def sync(base: str, phase: str, original: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    if phase == "before":
        for token in ("read-only-key", "tenant-admin"):
            with Client(config(base, token)) as denied:
                try:
                    denied.register_retention_generation(
                        REGISTER, idempotency_key="python-sync-denied"
                    )
                except ServerError as error:
                    assert error.status == 403
                else:
                    raise AssertionError("encrypted sync authorization bypass")
    with Client(config(base)) as client:
        registered = client.register_retention_generation(
            REGISTER, idempotency_key="encrypted-python-sync-register"
        )
        if phase == "before":
            try:
                client.build_retention_generation(
                    registered.generation, SHORT, idempotency_key="encrypted-python-sync-build"
                )
            except ServerError as error:
                check(error)
            else:
                raise AssertionError("encrypted sync physical cap bypass")
        ready = client.build_retention_generation(
            registered.generation, BUILD, idempotency_key="encrypted-python-sync-build"
        )
        receipts = [asdict(registered), asdict(ready)]
        if original is None:
            original = receipts
        else:
            assert receipts == [dict(item, idempotent_replay=True) for item in original]
        assert ready.state == "ready" or getattr(ready.state, "value", None) == "ready"
    return original


async def asynchronous(
    base: str, phase: str, original: list[dict[str, Any]] | None
) -> list[dict[str, Any]]:
    if phase == "before":
        for token in ("read-only-key", "tenant-admin"):
            async with AsyncClient(config(base, token)) as denied:
                try:
                    await denied.register_retention_generation(
                        REGISTER, idempotency_key="python-async-denied"
                    )
                except ServerError as error:
                    assert error.status == 403
                else:
                    raise AssertionError("encrypted async authorization bypass")
    async with AsyncClient(config(base)) as client:
        registered = await client.register_retention_generation(
            REGISTER, idempotency_key="encrypted-python-async-register"
        )
        if phase == "before":
            try:
                await client.build_retention_generation(
                    registered.generation, SHORT, idempotency_key="encrypted-python-async-build"
                )
            except ServerError as error:
                check(error)
            else:
                raise AssertionError("encrypted async physical cap bypass")
        ready = await client.build_retention_generation(
            registered.generation, BUILD, idempotency_key="encrypted-python-async-build"
        )
        receipts = [asdict(registered), asdict(ready)]
        if original is None:
            original = receipts
        else:
            assert receipts == [dict(item, idempotent_replay=True) for item in original]
    return original


def main() -> None:
    phase, base, file = sys.argv[1:]
    assert phase in ("before", "after")
    path = Path(file)
    original = json.loads(path.read_text()) if phase == "after" else {}
    result = {
        "sync": sync(base, phase, original.get("sync")),
        "async": asyncio.run(asynchronous(base, phase, original.get("async"))),
    }
    if phase == "before":
        path.write_text(json.dumps(result))
    print(f"ENCRYPTED RETENTION Python sync/async {phase} PASS")


if __name__ == "__main__":
    main()
