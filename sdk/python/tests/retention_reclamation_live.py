"""Actual sync/async HTTP, complete persistence and cross-client original-key replay."""

from __future__ import annotations

import asyncio
import json
import sys
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    RetentionDiscardFailedRequest,
    RetentionReclaimRequest,
    RetentionReclamationPlanRequest,
    ServerError,
    decode_retention_discard_failed_request,
    decode_retention_reclaim_request,
    encode_retention_discard_failed_request,
    encode_retention_reclaim_request,
)


async def exercise(base: str, async_mode: bool, phase: str, saved: Any, partner: Any) -> Any:
    name = "async" if async_mode else "sync"
    target = 2 if async_mode else 1

    def client(token: str = "language-terminal") -> Any:
        config = ClientConfig(base, token, allow_insecure_loopback=True, request_timeout=5)
        return AsyncClient(config) if async_mode else Client(config)

    async def close(sdk: Any) -> None:
        if async_mode:
            await sdk.aclose()
        else:
            sdk.close()

    async def call(sdk: Any, method: str, *args: Any, **kwargs: Any) -> Any:
        result = getattr(sdk, method)(*args, **kwargs)
        return await result if async_mode else result

    async def replay(sdk: Any, record: Any) -> None:
        reclaim = record["operation"] == "reclaim"
        decode = (
            decode_retention_reclaim_request if reclaim else decode_retention_discard_failed_request
        )
        method = (
            "reclaim_retention_generations" if reclaim else "discard_failed_retention_generations"
        )
        result = await call(sdk, method, decode(record["request"]), idempotency_key=record["key"])
        assert result.physical_progress is None
        assert asdict(result.receipt) == dict(
            record["receipt"],
            generations=tuple(record["receipt"]["generations"]),
            idempotent_replay=True,
        )

    sdk = client()
    try:
        if phase == "before":
            for token in ("read-key", "tenant-manager"):
                denied = client(token)
                try:
                    for method, denied_request in (
                        (
                            "plan_retention_reclamation",
                            RetentionReclamationPlanRequest("reclaim_retired"),
                        ),
                        ("reclaim_retention_generations", RetentionReclaimRequest((target,), 1)),
                        (
                            "discard_failed_retention_generations",
                            RetentionDiscardFailedRequest((target + 4,), 1),
                        ),
                    ):
                        try:
                            await call(
                                denied,
                                method,
                                denied_request,
                                **(
                                    {}
                                    if method.startswith("plan_")
                                    else {"idempotency_key": name + "-denied"}
                                ),
                            )
                        except ServerError as error:
                            assert error.status == 403
                        else:
                            raise AssertionError("terminal permission bypass")
                finally:
                    await close(denied)
            records = []
            for reclaim in (True, False):
                operation = "reclaim" if reclaim else "discard"
                page = await call(
                    sdk,
                    "plan_retention_reclamation",
                    RetentionReclamationPlanRequest(
                        "reclaim_retired" if reclaim else "discard_failed", limit=1
                    ),
                )
                assert page.continuation is not None
                next_page = await call(
                    sdk,
                    "plan_retention_reclamation",
                    RetentionReclamationPlanRequest(page.operation, continuation=page.continuation),
                )
                assert (
                    next_page.revision == page.revision
                    and next_page.observed_head == page.observed_head
                )
                request: Any = (
                    RetentionReclaimRequest((target,), page.revision)
                    if reclaim
                    else RetentionDiscardFailedRequest((target + 4, target + 7), page.revision)
                )
                encode = (
                    encode_retention_reclaim_request
                    if reclaim
                    else encode_retention_discard_failed_request
                )
                decode = (
                    decode_retention_reclaim_request
                    if reclaim
                    else decode_retention_discard_failed_request
                )
                method = (
                    "reclaim_retention_generations"
                    if reclaim
                    else "discard_failed_retention_generations"
                )
                text, key = encode(request), name + "-terminal-" + operation
                result = await call(sdk, method, decode(text), idempotency_key=key)
                assert not result.receipt.idempotent_replay and result.physical_progress is not None
                record = {
                    "operation": operation,
                    "request": text,
                    "key": key,
                    "receipt": asdict(result.receipt),
                }
                await replay(sdk, record)
                try:
                    await call(
                        sdk,
                        method,
                        replace(request, limits=replace(request.limits, deadline_ms=29999)),
                        idempotency_key=key,
                    )
                except ServerError as error:
                    assert error.status == 409 and error.code == "CONFLICT"
                else:
                    raise AssertionError("persisted parameter drift accepted")
                records.append(record)
            saved = {"records": records}
        assert saved is not None
        for record in partner["records"] if phase == "cross" else saved["records"]:
            await replay(sdk, record)
        if phase == "cross":
            page = await call(
                sdk,
                "plan_retention_reclamation",
                RetentionReclamationPlanRequest("reclaim_retired", limit=1),
            )
            assert page.continuation is not None
            saved["continuation"] = page.continuation
        if phase == "after":
            try:
                await call(
                    sdk,
                    "plan_retention_reclamation",
                    RetentionReclamationPlanRequest(
                        "reclaim_retired", continuation=saved["continuation"]
                    ),
                )
            except ServerError as error:
                assert error.status == 409
            else:
                raise AssertionError("prior process plan cursor accepted")
        return saved
    finally:
        await close(sdk)


def main() -> None:
    phase, base, filename = sys.argv[1:]
    assert phase in ("before", "cross", "after")
    path = Path(filename)
    saved = {} if phase == "before" else json.loads(path.read_text())
    ts = (
        json.loads(path.with_name("typescript-terminal-cursor.json").read_text())
        if phase == "cross"
        else None
    )
    for async_mode in (False, True):
        name = "async" if async_mode else "sync"
        partner = saved.get("sync") if async_mode else (None if ts is None else ts["ts"])
        saved[name] = asyncio.run(exercise(base, async_mode, phase, saved.get(name), partner))
    if phase != "after":
        path.write_text(json.dumps(saved))
    print(f"RETENTION TERMINAL Python sync/async {phase} PASS")


if __name__ == "__main__":
    main()
