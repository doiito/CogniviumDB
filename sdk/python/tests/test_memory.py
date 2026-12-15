from __future__ import annotations

import asyncio
import copy
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

import pytest
from test_client import FakeAsyncTransport, FakeSyncTransport, _config, _json_response

from cogniviumdb import AsyncClient, Client, ProtocolError
from cogniviumdb.memory import (
    parse_managed_write_response,
    parse_memory_consolidation_record,
    parse_memory_feedback_adjudication_record,
    parse_memory_feedback_adjudication_search_response,
    parse_memory_feedback_adjudication_state,
    parse_memory_feedback_record,
    parse_memory_feedback_search_response,
    parse_memory_list,
    parse_memory_record,
    parse_memory_search_response,
    parse_memory_ttl_reap_response,
)


def corpus() -> dict[str, Any]:
    return cast(
        dict[str, Any],
        json.loads(
            (Path(__file__).resolve().parents[2] / "contract/v1-memory-responses.json").read_text()
        ),
    )


def cases() -> list[tuple[Callable[[Any], Any], dict[str, Any]]]:
    fixture = corpus()
    result: list[tuple[Callable[[Any], Any], dict[str, Any]]] = [
        (parse_managed_write_response, fixture["managed_write"])
    ]
    result += [(parse_memory_record, value) for value in fixture["memories"]]
    result += [(parse_memory_record, fixture["tombstone"])]
    result += [
        (parse_memory_search_response, fixture[name]) for name in ("search", "search_minimal")
    ]
    result += [(parse_memory_ttl_reap_response, fixture[name]) for name in ("ttl", "ttl_minimal")]
    result += [(parse_memory_feedback_record, value) for value in fixture["feedbacks"]]
    result += [
        (parse_memory_feedback_search_response, fixture[name])
        for name in ("feedback_search", "feedback_search_minimal")
    ]
    result += [
        (parse_memory_feedback_adjudication_state, fixture["feedback_adjudication_state"]),
        (
            parse_memory_feedback_adjudication_search_response,
            fixture["feedback_adjudication_search"],
        ),
        (
            parse_memory_feedback_adjudication_search_response,
            fixture["feedback_adjudication_search_minimal"],
        ),
        (
            parse_memory_feedback_adjudication_record,
            fixture["feedback_adjudication_search"]["records"][0],
        ),
    ]
    result += [(parse_memory_consolidation_record, value) for value in fixture["consolidations"]]
    return result


@pytest.mark.parametrize(("parse", "value"), cases())
def test_complete_rust_corpus_and_unknown_fields(
    parse: Callable[[Any], Any], value: dict[str, Any]
) -> None:
    value["future_field"] = {"nested": ["preserved"]}
    result = parse(value)
    assert result.raw == value
    assert result.raw["future_field"] == {"nested": ["preserved"]}


@pytest.mark.parametrize(("parse", "value"), cases())
def test_missing_and_malformed_required_fields(
    parse: Callable[[Any], Any], value: dict[str, Any]
) -> None:
    optional = {
        "adjudication_id",
        "event_time",
        "feedback_adjudication_ids",
        "derivation",
        "next_after",
        "previous_adjudication_id",
        "trace",
    }
    for key in value:
        if key in optional:
            continue
        missing = copy.deepcopy(value)
        del missing[key]
        with pytest.raises(ProtocolError):
            parse(missing)
        if key == "content":  # Deliberately arbitrary JSON; Rust owns business validation.
            continue
        malformed = copy.deepcopy(value)
        malformed[key] = {"secret-value-must-not-leak": "token"}
        with pytest.raises(ProtocolError) as error:
            parse(malformed)
        assert "secret-value-must-not-leak" not in str(error.value)
        assert "token" not in str(error.value)


def test_nested_contracts_nulls_discriminants_and_integer_ranges() -> None:
    fixture = corpus()
    records = parse_memory_list(fixture["memories"])
    assert tuple(record.kind for record in records) == (
        "working",
        "episodic",
        "procedural",
        "reflective",
    )
    assert records[3].derivation is not None
    assert records[3].derivation.proof_digest.algorithm == "blake3"
    assert parse_memory_search_response(fixture["search_minimal"]).trace is None
    assert (
        parse_memory_feedback_search_response(fixture["feedback_search_minimal"]).next_after is None
    )
    assert (
        parse_memory_feedback_adjudication_search_response(
            fixture["feedback_adjudication_search_minimal"]
        ).next_after
        is None
    )
    adjudication = parse_memory_feedback_adjudication_search_response(
        fixture["feedback_adjudication_search"]
    )
    assert adjudication.records[0].disposition == "invalidated"
    assert adjudication.next_after is not None and adjudication.next_after.revision == 1
    assert parse_memory_ttl_reap_response(fixture["ttl_minimal"]).next_after is None
    record = fixture["memories"][0]
    del record["event_time"]
    assert parse_memory_record(record).event_time is None
    for bad in (True, -1, 1.5, 1 << 64, float("nan"), float("inf")):
        with pytest.raises(ProtocolError):
            parse_managed_write_response({**fixture["managed_write"], "version": bad})
    assert (
        parse_managed_write_response({**fixture["managed_write"], "version": (1 << 64) - 1}).version
        == (1 << 64) - 1
    )
    for bad in (-(1 << 63) - 1, 1 << 63, True):
        with pytest.raises(ProtocolError):
            parse_memory_record({**record, "event_time": bad})
    assert parse_memory_record({**record, "event_time": -(1 << 63)}).event_time == -(1 << 63)
    for bad in (-1, 1 << 32, True):
        with pytest.raises(ProtocolError):
            parse_memory_consolidation_record(
                {**fixture["consolidations"][0], "policy_version": bad}
            )
    for index, target in enumerate(fixture["feedbacks"]):
        parsed = parse_memory_feedback_record(target)
        assert parsed.target.target_type == ("memory", "claim", "evidence", "query_answer")[index]
        for key in target["target"]:
            bad_target = copy.deepcopy(target)
            del bad_target["target"][key]
            with pytest.raises(ProtocolError):
                parse_memory_feedback_record(bad_target)
    for field in ("actor_kind", "authority", "signal"):
        with pytest.raises(ProtocolError):
            parse_memory_feedback_record({**fixture["feedbacks"][0], field: "future-secret-enum"})
    for field in ("derivation", "trace", "next_after"):
        parse, original = {
            "derivation": (parse_memory_record, record),
            "trace": (parse_memory_search_response, fixture["search"]),
            "next_after": (parse_memory_feedback_search_response, fixture["feedback_search"]),
        }[field]
        assert parse({**original, field: None}) is not None
        with pytest.raises(ProtocolError):
            parse({**original, field: []})


def responses() -> list[Any]:
    fixture = corpus()
    return [
        fixture["managed_write"],
        fixture["memories"],
        fixture["search"],
        fixture["ttl"],
        fixture["managed_write"],
        fixture["managed_write"],
        fixture["managed_write"],
        fixture["feedbacks"][0],
        fixture["feedback_search"],
        fixture["managed_write"],
        fixture["feedback_adjudication_state"],
        fixture["feedback_adjudication_search"],
        fixture["managed_write"],
        fixture["consolidations"][0],
    ]


def test_all_fourteen_sync_helpers_return_typed_models() -> None:
    transport = FakeSyncTransport([_json_response(value) for value in responses()])
    with Client(_config(), transport=transport) as client:
        assert client.upsert_memory({}, idempotency_key="upsert").version == 1
        assert len(client.list_memories()) == 4
        assert client.search_memories({}).effective_at == -1
        assert client.reap_expired_memories({}, idempotency_key="ttl").reaped == 1
        assert client.delete_memory("m", {}, idempotency_key="delete").commit_seq == 7
        assert client.record_memory_feedback({}, idempotency_key="feedback").id == "memory-1"
        assert client.record_reviewed_memory_feedback({}, idempotency_key="reviewed").version == 1
        assert client.get_memory_feedback("f").target.target_type == "memory"
        assert len(client.search_memory_feedback({}).records) == 4
        assert (
            client.adjudicate_memory_feedback("f", {}, idempotency_key="adjudicate").commit_seq == 7
        )
        assert client.get_memory_feedback_adjudication("f").disposition == "invalidated"
        assert len(client.search_memory_feedback_adjudications("f", {}).records) == 1
        assert client.consolidate_memory({}, idempotency_key="consolidate").trace_id == "trace-1"
        assert client.get_memory_consolidation("c").mode == "derive_lesson"
    assert len(transport.requests) == 14
    assert transport.closed


def test_all_fourteen_async_helpers_return_typed_models() -> None:
    async def scenario() -> None:
        transport = FakeAsyncTransport([_json_response(value) for value in responses()])
        async with AsyncClient(_config(), transport=transport) as client:
            assert (await client.upsert_memory({}, idempotency_key="upsert")).version == 1
            assert len(await client.list_memories()) == 4
            assert (await client.search_memories({})).effective_at == -1
            assert (await client.reap_expired_memories({}, idempotency_key="ttl")).reaped == 1
            assert (await client.delete_memory("m", {}, idempotency_key="delete")).commit_seq == 7
            assert (
                await client.record_memory_feedback({}, idempotency_key="feedback")
            ).id == "memory-1"
            assert (
                await client.record_reviewed_memory_feedback({}, idempotency_key="reviewed")
            ).version == 1
            assert (await client.get_memory_feedback("f")).target.target_type == "memory"
            assert len((await client.search_memory_feedback({})).records) == 4
            assert (
                await client.adjudicate_memory_feedback("f", {}, idempotency_key="adjudicate")
            ).commit_seq == 7
            assert (await client.get_memory_feedback_adjudication("f")).disposition == "invalidated"
            assert len((await client.search_memory_feedback_adjudications("f", {})).records) == 1
            assert (
                await client.consolidate_memory({}, idempotency_key="consolidate")
            ).trace_id == "trace-1"
            assert (await client.get_memory_consolidation("c")).mode == "derive_lesson"
        assert len(transport.requests) == 14
        assert transport.closed

    asyncio.run(scenario())
