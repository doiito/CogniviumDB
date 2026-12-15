"""Actual sync/async clients invoked by a source-bound daemon harness."""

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
    RetentionFailRequest,
    RetentionRegisterRequest,
    ServerError,
)


def config(base: str, token: str = "language-manager") -> ClientConfig:
    return ClientConfig(base, token, allow_insecure_loopback=True, request_timeout=5)


REGISTER = RetentionRegisterRequest("retention.paged", '{"version":1}')
FAIL = RetentionFailRequest("BUILD_FAILED")
BOUNDED = RetentionBuildRequest(maximum_metadata_operations=1)


def before_sync(base: str) -> list[dict[str, Any]]:
    for token in ("read-key", "tenant-manager"):
        with Client(config(base, token)) as denied:
            try:
                denied.register_retention_generation(REGISTER, idempotency_key="sync-denied")
            except ServerError as error:
                assert error.status == 403
            else:
                raise AssertionError("sync authorization bypass")
    with Client(config(base)) as sdk:
        registered = sdk.register_retention_generation(REGISTER, idempotency_key="sync-register")
        assert registered.generation == 1 and registered.commit_seq == 2
        try:
            sdk.build_retention_generation(1, BOUNDED, idempotency_key="sync-bounded")
        except ServerError as error:
            progress = error.retention_build_progress()
            assert error.code == "IO_OPERATION_LIMIT" and progress and progress.io
            assert progress.io.metadata_operations == 1
        else:
            raise AssertionError("sync physical budget bypass")
        ready = sdk.build_retention_generation(1, idempotency_key="sync-build")
        failed = sdk.fail_retention_generation(1, FAIL, idempotency_key="sync-fail")
        assert ready.commit_seq == 3 and failed.commit_seq == 4
    return [asdict(registered), asdict(ready), asdict(failed)]


async def before_async(base: str) -> list[dict[str, Any]]:
    for token in ("read-key", "tenant-manager"):
        async with AsyncClient(config(base, token)) as denied:
            try:
                await denied.register_retention_generation(REGISTER, idempotency_key="async-denied")
            except ServerError as error:
                assert error.status == 403
            else:
                raise AssertionError("async authorization bypass")
    async with AsyncClient(config(base)) as sdk:
        registered = await sdk.register_retention_generation(
            REGISTER, idempotency_key="async-register"
        )
        assert registered.generation == 2 and registered.commit_seq == 5
        try:
            await sdk.build_retention_generation(2, BOUNDED, idempotency_key="async-bounded")
        except ServerError as error:
            progress = error.retention_build_progress()
            assert error.code == "IO_OPERATION_LIMIT" and progress and progress.io
            assert progress.io.metadata_operations == 1
        else:
            raise AssertionError("async physical budget bypass")
        ready = await sdk.build_retention_generation(2, idempotency_key="async-build")
        failed = await sdk.fail_retention_generation(2, FAIL, idempotency_key="async-fail")
        assert ready.commit_seq == 6 and failed.commit_seq == 7
    return [asdict(registered), asdict(ready), asdict(failed)]


def after_sync(base: str, original: list[dict[str, Any]]) -> None:
    with Client(config(base)) as sdk:
        receipts = [
            sdk.register_retention_generation(REGISTER, idempotency_key="sync-register"),
            sdk.build_retention_generation(1, idempotency_key="sync-build"),
            sdk.fail_retention_generation(1, FAIL, idempotency_key="sync-fail"),
        ]
    for receipt, expected in zip(receipts, original, strict=True):
        assert asdict(receipt) == dict(expected, idempotent_replay=True)


async def after_async(base: str, original: list[dict[str, Any]]) -> None:
    async with AsyncClient(config(base)) as sdk:
        receipts = [
            await sdk.register_retention_generation(REGISTER, idempotency_key="async-register"),
            await sdk.build_retention_generation(2, idempotency_key="async-build"),
            await sdk.fail_retention_generation(2, FAIL, idempotency_key="async-fail"),
        ]
    for receipt, expected in zip(receipts, original, strict=True):
        assert asdict(receipt) == dict(expected, idempotent_replay=True)


def main() -> None:
    phase, base, file = sys.argv[1:]
    path = Path(file)
    if phase == "before":
        original = {"sync": before_sync(base), "async": asyncio.run(before_async(base))}
        path.write_text(json.dumps(original))
        # Original operation receipts must remain available even before restart.
    else:
        assert phase == "after"
        original = json.loads(path.read_text())
    after_sync(base, original["sync"])
    asyncio.run(after_async(base, original["async"]))
    print(f"RETENTION MANAGEMENT Python sync/async {phase} PASS")


if __name__ == "__main__":
    main()
