"""Real sync/async transport switches; shared flow, not a replacement transport."""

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
    RetentionRegisterRequest,
    RetentionSwitchLimits,
    RetentionSwitchRequest,
    ServerError,
)

REGISTER = RetentionRegisterRequest("retention.paged", '{"version":1}')


async def exercise(
    base: str, async_mode: bool, phase: str, original: list[dict[str, Any]] | None
) -> list[dict[str, Any]]:
    prefix = "async" if async_mode else "sync"
    generation = 3 if async_mode else 1
    expected = 1 if async_mode else None

    def client(token: str = "language-manager") -> Any:
        config = ClientConfig(base, token, allow_insecure_loopback=True, request_timeout=5)
        return AsyncClient(config) if async_mode else Client(config)

    async def close(sdk: Any) -> None:
        if async_mode:
            await sdk.aclose()
        else:
            sdk.close()

    async def call(
        sdk: Any, operation: str, target: int, body: RetentionSwitchRequest, key: str
    ) -> Any:
        result = getattr(sdk, f"{operation}_retention_generation")(
            target, body, idempotency_key=f"{prefix}-{key}"
        )
        return await result if async_mode else result

    async def prepare(sdk: Any, target: int) -> None:
        registered = sdk.register_retention_generation(
            REGISTER, idempotency_key=f"{prefix}-reg-{target}"
        )
        if async_mode:
            registered = await registered
        assert registered.generation == target
        ready = sdk.build_retention_generation(target, idempotency_key=f"{prefix}-build-{target}")
        if async_mode:
            ready = await ready
        assert ready.state == "ready"

    first = RetentionSwitchRequest(expected)
    next_body = RetentionSwitchRequest(generation)
    back = RetentionSwitchRequest(generation + 1)
    if phase == "before":
        for token in ("read-key", "tenant-manager"):
            denied = client(token)
            try:
                for operation in ("activate", "rollback"):
                    try:
                        await call(
                            denied, operation, generation, RetentionSwitchRequest(999), "denied"
                        )
                    except ServerError as error:
                        assert error.status == 403
                    else:
                        raise AssertionError("switch authorization bypass")
            finally:
                await close(denied)
    sdk = client()
    try:
        if phase == "before":
            await prepare(sdk, generation)
            try:
                await call(sdk, "activate", generation, RetentionSwitchRequest(999), "first")
            except ServerError as error:
                assert error.code == "RETENTION_SWITCH_CAS" and error.status == 409
                assert error.retention_build_progress() is None
            else:
                raise AssertionError("bad CAS accepted")
            active = await call(sdk, "activate", generation, first, "first")
            await prepare(sdk, generation + 1)
            next_active = await call(sdk, "activate", generation + 1, next_body, "next")
            observer = client("read-key")
            try:
                retired = observer.retention_generation(generation)
                if async_mode:
                    retired = await retired
            finally:
                await close(observer)
            assert retired.state == "retired"
            replay = await call(sdk, "activate", generation, first, "first")
            assert asdict(replay) == dict(asdict(active), idempotent_replay=True)
            rolled = await call(sdk, "rollback", generation, back, "back")
            original = [asdict(item) for item in (active, next_active, rolled)]
            offset = 7 if async_mode else 0
            assert [item["commit_seq"] for item in original] == [4 + offset, 7 + offset, 8 + offset]
        assert original is not None
        receipts = [
            await call(sdk, "activate", generation, first, "first"),
            await call(sdk, "activate", generation + 1, next_body, "next"),
            await call(sdk, "rollback", generation, back, "back"),
        ]
        for receipt, saved in zip(receipts, original, strict=True):
            assert asdict(receipt) == dict(saved, idempotent_replay=True)
        try:
            await call(
                sdk,
                "activate",
                generation,
                RetentionSwitchRequest(expected, RetentionSwitchLimits(deadline_ms=29999)),
                "first",
            )
        except ServerError as error:
            assert error.status == 409 and error.code == "CONFLICT"
        else:
            raise AssertionError("limits drift did not conflict")
        return original
    finally:
        await close(sdk)


def main() -> None:
    phase, base, file = sys.argv[1:]
    assert phase in ("before", "after")
    path = Path(file)
    original = {} if phase == "before" else json.loads(path.read_text())
    for async_mode in (False, True):
        name = "async" if async_mode else "sync"
        original[name] = asyncio.run(exercise(base, async_mode, phase, original.get(name)))
    if phase == "before":
        path.write_text(json.dumps(original))
    print(f"RETENTION SWITCH Python sync/async {phase} PASS")


if __name__ == "__main__":
    main()
