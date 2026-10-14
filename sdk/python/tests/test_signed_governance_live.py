from __future__ import annotations

import asyncio
import json
import os
import stat
from pathlib import Path
from typing import Any

import pytest

from cogniviumdb import AsyncClient, Client, ClientConfig

SCENARIO_ENVIRONMENT = "COGNIVIUM_SIGNED_SDK_SCENARIO"
SCENARIO_FIELDS = {
    "format",
    "base_url",
    "deletion_id",
    "initial_revision",
    "initial_revision_commit_seq",
    "source",
    "reason",
    "initiator_bearer_token",
    "approval_bearer_token",
    "reader_bearer_token",
}


def test_signed_governance_sync() -> None:
    scenario = _scenario()
    config = ClientConfig(
        scenario["base_url"],
        scenario["initiator_bearer_token"],
        request_timeout=10.0,
        allow_insecure_loopback=True,
    )
    with Client(config) as client:
        establish = _establish_request(scenario)
        first = client.establish_deletion_hold(
            scenario["deletion_id"], scenario["approval_bearer_token"], establish
        )
        establish_commit = _receipt(
            first,
            scenario["initial_revision"] + 1,
            False,
        )
        assert establish_commit > scenario["initial_revision_commit_seq"]
        replay = client.establish_deletion_hold(
            scenario["deletion_id"], scenario["approval_bearer_token"], establish
        )
        _same_receipt(first, replay)
        assert (
            _receipt(
                replay,
                scenario["initial_revision"] + 1,
                True,
            )
            == establish_commit
        )
        release = _release_request(scenario, establish_commit)
        released = client.release_deletion_hold(
            scenario["deletion_id"], scenario["approval_bearer_token"], release
        )
        release_commit = _receipt(
            released,
            scenario["initial_revision"] + 2,
            False,
        )
        assert release_commit == establish_commit + 1
        release_replay = client.release_deletion_hold(
            scenario["deletion_id"], scenario["approval_bearer_token"], release
        )
        _same_receipt(released, release_replay)
        assert (
            _receipt(
                release_replay,
                scenario["initial_revision"] + 2,
                True,
            )
            == release_commit
        )
    reader_config = ClientConfig(
        scenario["base_url"],
        scenario["reader_bearer_token"],
        request_timeout=10.0,
        allow_insecure_loopback=True,
    )
    with Client(reader_config) as reader:
        _record(reader.get_deletion_record(scenario["deletion_id"]), scenario, release_commit)


def test_signed_governance_async() -> None:
    asyncio.run(_async_governance())


async def _async_governance() -> None:
    scenario = _scenario()
    config = ClientConfig(
        scenario["base_url"],
        scenario["initiator_bearer_token"],
        request_timeout=10.0,
        allow_insecure_loopback=True,
    )
    async with AsyncClient(config) as client:
        establish = _establish_request(scenario)
        first = await client.establish_deletion_hold(
            scenario["deletion_id"], scenario["approval_bearer_token"], establish
        )
        establish_commit = _receipt(
            first,
            scenario["initial_revision"] + 1,
            False,
        )
        assert establish_commit > scenario["initial_revision_commit_seq"]
        replay = await client.establish_deletion_hold(
            scenario["deletion_id"], scenario["approval_bearer_token"], establish
        )
        _same_receipt(first, replay)
        assert (
            _receipt(
                replay,
                scenario["initial_revision"] + 1,
                True,
            )
            == establish_commit
        )
        release = _release_request(scenario, establish_commit)
        released = await client.release_deletion_hold(
            scenario["deletion_id"], scenario["approval_bearer_token"], release
        )
        release_commit = _receipt(
            released,
            scenario["initial_revision"] + 2,
            False,
        )
        assert release_commit == establish_commit + 1
        release_replay = await client.release_deletion_hold(
            scenario["deletion_id"], scenario["approval_bearer_token"], release
        )
        _same_receipt(released, release_replay)
        assert (
            _receipt(
                release_replay,
                scenario["initial_revision"] + 2,
                True,
            )
            == release_commit
        )
    reader_config = ClientConfig(
        scenario["base_url"],
        scenario["reader_bearer_token"],
        request_timeout=10.0,
        allow_insecure_loopback=True,
    )
    async with AsyncClient(reader_config) as reader:
        _record(
            await reader.get_deletion_record(scenario["deletion_id"]),
            scenario,
            release_commit,
        )


def _scenario() -> dict[str, Any]:
    raw_path = os.getenv(SCENARIO_ENVIRONMENT)
    if raw_path is None:
        pytest.skip("signed governance scenario is not set")
    path = Path(raw_path)
    metadata = path.stat()
    assert stat.S_ISREG(metadata.st_mode)
    assert stat.S_IMODE(metadata.st_mode) == 0o600
    assert 0 < metadata.st_size <= 64 * 1024
    value: object = json.loads(path.read_bytes().decode("utf-8"))
    assert isinstance(value, dict) and set(value) == SCENARIO_FIELDS
    assert value["format"] == "cognivium.signed-sdk-governance-e2e.v1"
    for name in (
        "base_url",
        "deletion_id",
        "source",
        "reason",
        "initiator_bearer_token",
        "approval_bearer_token",
        "reader_bearer_token",
    ):
        assert isinstance(value[name], str) and value[name]
    for name in ("initial_revision", "initial_revision_commit_seq"):
        assert (
            isinstance(value[name], int) and not isinstance(value[name], bool) and value[name] > 0
        )
    return value


def _establish_request(scenario: dict[str, Any]) -> dict[str, Any]:
    return {
        "source": scenario["source"],
        "reason": scenario["reason"],
        "expected_revision": scenario["initial_revision"],
        "expected_revision_commit_seq": scenario["initial_revision_commit_seq"],
    }


def _release_request(scenario: dict[str, Any], establish_commit: int) -> dict[str, Any]:
    return {
        "expected_revision": scenario["initial_revision"] + 1,
        "expected_revision_commit_seq": establish_commit,
    }


def _receipt(value: object, version: int, replay: bool) -> int:
    assert isinstance(value, dict)
    assert isinstance(value.get("id"), str) and value["id"]
    assert isinstance(value.get("trace_id"), str) and value["trace_id"]
    assert value.get("version") == version
    assert value.get("idempotent_replay") is replay
    commit = value.get("commit_seq")
    assert isinstance(commit, int) and not isinstance(commit, bool) and commit > 0
    return commit


def _same_receipt(first: object, second: object) -> None:
    assert isinstance(first, dict) and isinstance(second, dict)
    assert {key: first.get(key) for key in ("id", "version", "commit_seq", "trace_id")} == {
        key: second.get(key) for key in ("id", "version", "commit_seq", "trace_id")
    }


def _record(value: object, scenario: dict[str, Any], release_commit: int) -> None:
    assert isinstance(value, dict)
    assert value.get("revision") == scenario["initial_revision"] + 2
    assert value.get("revision_commit_seq") == release_commit
    assert value.get("hold") is None
