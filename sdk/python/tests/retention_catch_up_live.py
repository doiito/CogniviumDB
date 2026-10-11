"""Actual sync/async clients sharing an ephemeral test locator with Node."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    RetentionCatchUpRequest,
    RetentionCatchUpSessionRequest,
    RetentionCatchUpSessionSwitchRequest,
    RetentionSwitchLimits,
    RetentionSwitchRequest,
    ServerError,
)


def snapshot(receipt: Any) -> dict[str, Any]:
    return {
        **asdict(receipt),
        "generation": str(receipt.generation),
        "commit_seq": str(receipt.commit_seq),
    }


async def exercise(base: str, phase: str, saved: Any) -> Any:
    async_mode = phase in ("async-activate", "after-async")

    def client(token: str = "language-catch") -> Any:
        config = ClientConfig(base, token, allow_insecure_loopback=True, request_timeout=5)
        return AsyncClient(config) if async_mode else Client(config)

    async def call(sdk: Any, method: str, *args: Any, **kwargs: Any) -> Any:
        result = getattr(sdk, method)(*args, **kwargs)
        return await result if async_mode else result

    async def close(sdk: Any) -> None:
        if async_mode:
            await sdk.aclose()
        else:
            sdk.close()

    async def denied(sdk: Any, method: str, body: Any, status: int) -> None:
        try:
            await call(sdk, method, body)
        except ServerError as error:
            assert error.status == status
        else:
            raise AssertionError("catch-up did not fail closed")

    sdk = client()
    try:
        if phase == "sync-prepare":
            for token in ("read-key", "tenant-manager"):
                limited = client(token)
                try:
                    await denied(
                        limited, "catch_up_retention_generation", RetentionCatchUpRequest(1), 403
                    )
                finally:
                    await close(limited)
            original = RetentionCatchUpRequest(1)
            prepared = await call(sdk, "catch_up_retention_generation", original)
            locator = RetentionCatchUpSessionRequest(prepared.session)
            assert await call(sdk, "retention_catch_up_status", locator) == prepared
            foreign = client("foreign-catch")
            try:
                await denied(foreign, "retention_catch_up_status", locator, 404)
            finally:
                await close(foreign)
            assert await call(sdk, "retention_catch_up_status", locator) == prepared
            return {
                "original_limits": asdict(original.limits),
                "session": prepared.session,
                "head": prepared.observation.observed_head,
                "receipts": [],
            }
        if phase == "async-activate":
            locator = RetentionCatchUpSessionRequest(saved["session"])
            status = await call(sdk, "retention_catch_up_status", locator)
            assert status.observation.generation == 2
            receipt = await call(
                sdk,
                "activate_retention_catch_up_session",
                RetentionCatchUpSessionSwitchRequest(saved["session"], 1),
                idempotency_key="language-catch-activate-2",
            )
            assert receipt.generation == 2 and receipt.commit_seq == saved["head"] + 1
            saved["head"] = receipt.commit_seq
            saved["receipts"].append(
                {
                    "operation": "activate",
                    "generation": "2",
                    "expected_active": "1",
                    "key": "language-catch-activate-2",
                    "receipt": snapshot(receipt),
                }
            )
            await denied(sdk, "retention_catch_up_status", locator, 404)
            retired = await call(sdk, "catch_up_retention_generation", RetentionCatchUpRequest(1))
            assert retired.observation.state == "retired"
            saved["session"] = retired.session
            return saved
        assert phase in ("after-sync", "after-async")
        await denied(
            sdk, "retention_catch_up_status", RetentionCatchUpSessionRequest(saved["session"]), 404
        )
        for record in saved["receipts"]:
            request = RetentionSwitchRequest(
                None if record["expected_active"] is None else int(record["expected_active"]),
                RetentionSwitchLimits(**saved["original_limits"]),
            )
            receipt = await call(
                sdk,
                f"{record['operation']}_retention_generation",
                int(record["generation"]),
                request,
                idempotency_key=record["key"],
            )
            assert snapshot(receipt) == dict(record["receipt"], idempotent_replay=True)
        fresh = await call(sdk, "catch_up_retention_generation", RetentionCatchUpRequest(2))
        released = await call(
            sdk, "cancel_retention_catch_up_session", RetentionCatchUpSessionRequest(fresh.session)
        )
        assert released.released is True
        return saved
    finally:
        await close(sdk)


def main() -> None:
    phase, base, file = sys.argv[1:]
    path = Path(file)
    saved = None if phase == "sync-prepare" else json.loads(path.read_text())
    saved = asyncio.run(exercise(base, phase, saved))
    if not phase.startswith("after-"):
        # Private short-lived test IPC only, never a durable resumable capability.
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "w") as stream:
            json.dump(saved, stream)
    print(f"RETENTION CATCH UP Python {phase} PASS")


if __name__ == "__main__":
    main()
