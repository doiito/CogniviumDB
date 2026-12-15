"""Actual sync/async fresh physical checks against the ordinary local daemon."""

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
    RetentionInspectionLimits,
    RetentionScrubRequest,
    ServerError,
)


async def exercise(base: str, async_mode: bool, phase: str) -> dict[str, Any]:
    def client(token: str = "language-scrub") -> Any:
        config = ClientConfig(base, token, allow_insecure_loopback=True, request_timeout=5)
        return AsyncClient(config) if async_mode else Client(config)

    async def close(sdk: Any) -> None:
        if async_mode:
            await sdk.aclose()
        else:
            sdk.close()

    async def call(sdk: Any, request: RetentionScrubRequest | None = None) -> Any:
        pending = sdk.scrub_retention_generation(1, request)
        return await pending if async_mode else pending

    async def denied(sdk: Any, status: int, request: RetentionScrubRequest | None = None) -> None:
        try:
            await call(sdk, request)
        except ServerError as error:
            assert error.status == status and error.retention_build_progress() is None
            assert "schedule.data" not in str(error)
        else:
            raise AssertionError("scrub accepted invalid physical state/authority/budget")

    sdk = client()
    try:
        if phase == "damaged":
            await denied(sdk, 500)
            return {}
        if phase == "before":
            for token in ("read-key", "tenant-manager"):
                observer = client(token)
                try:
                    await denied(observer, 403)
                finally:
                    await close(observer)
            await denied(
                sdk,
                503,
                RetentionScrubRequest(RetentionInspectionLimits(maximum_metadata_operations=1)),
            )
        proofs = [await call(sdk), await call(sdk)]
        for proof in proofs:
            assert proof.generation == 1 and proof.state == "ready"
            assert proof.scope == "base_artifact" and proof.full_artifact
            assert proof.checked_artifacts > 0 and proof.device_read_bytes > 0
            assert proof.device_write_bytes == 0
        assert proofs[0] == proofs[1]
        return asdict(proofs[0])
    finally:
        await close(sdk)


def main() -> None:
    phase, base, file = sys.argv[1:]
    assert phase in ("before", "damaged", "restored", "after")
    path = Path(file)
    original = {} if phase == "before" else json.loads(path.read_text())
    for async_mode in (False, True):
        name = "async" if async_mode else "sync"
        proof = asyncio.run(exercise(base, async_mode, phase))
        if phase == "before":
            original[name] = proof
        elif phase != "damaged":
            assert proof == original[name]
    if phase == "before":
        path.write_text(json.dumps(original))
    print(f"RETENTION SCRUB Python sync/async {phase} PASS")


if __name__ == "__main__":
    main()
