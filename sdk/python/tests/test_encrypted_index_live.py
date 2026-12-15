from __future__ import annotations

import asyncio
import os

import pytest

from cogniviumdb import AsyncClient, Client, ClientConfig

BASE_URL = os.getenv("COGNIVIUM_ENCRYPTED_INDEX_E2E_BASE_URL")
TOKEN = os.getenv("COGNIVIUM_ENCRYPTED_INDEX_E2E_TOKEN")


@pytest.mark.skipif(not BASE_URL or not TOKEN, reason="requires an encrypted live service")
def test_encrypted_index_switch_sync_and_async() -> None:
    assert BASE_URL is not None and TOKEN is not None
    config = ClientConfig(
        BASE_URL,
        TOKEN,
        allow_insecure_loopback=BASE_URL.startswith("http://"),
    )
    with Client(config) as client:
        active = client.active_index_generation("claim-fulltext")
        assert active["generation"] == 2 and active["state"] == "active"
        ready = client.index_generation("claim-fulltext", 3)
        assert ready["generation"] == 3 and ready["state"] == "ready"
        switched = client.activate_index_generation(
            "claim-fulltext",
            {"generation": 3, "expected_active_generation": 2},
            idempotency_key="python-activate-3",
        )
        assert switched["version"] == 3 and switched["commit_seq"] == 5

    async def verify() -> None:
        async with AsyncClient(config) as client:
            active = await client.active_index_generation("claim-fulltext")
            assert active["generation"] == 3 and active["state"] == "active"

    asyncio.run(verify())
