from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from cogniviumdb import ClientConfig, ConfigurationError, InvalidRequestError
from cogniviumdb.endpoint import (
    ACK_OUTBOX,
    CONSOLIDATE_MEMORY,
    GRAPH_RAG,
    INGEST,
    QUERY,
    QUERY_PAGE,
    QUERY_SQL,
    REAP_EXPIRED_MEMORIES,
    RECORD_MEMORY_FEEDBACK,
    RECORD_REVIEWED_MEMORY_FEEDBACK,
    REGISTER_CONTEXT,
    SEARCH_MEMORIES,
    SEARCH_MEMORY_FEEDBACK,
    UPSERT_MEMORY,
    UPSERT_SEMANTIC_DOCUMENT,
    adjudicate_memory_feedback,
    delete_memory,
    establish_deletion_hold,
    get_deletion_record,
    get_memory_consolidation,
    get_memory_feedback,
    get_memory_feedback_adjudication,
    list_memories,
    outbox,
    release_deletion_hold,
    search_memory_feedback_adjudications,
    semantic_export,
)
from cogniviumdb.schema_page import SchemaPageRequest, schema_page_endpoint
from cogniviumdb.semantic_page import (
    ProjectionRowsPageRequest,
    SemanticDerivedPageRequest,
    projection_rows_page_endpoint,
    semantic_derived_page_endpoint,
)


def _contract(name: str) -> dict[str, Any]:
    path = Path(__file__).resolve().parents[2] / "contract" / name
    value: Any = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(value, dict)
    return value


def test_endpoint_manifest_and_golden_paths_are_exact() -> None:
    manifest = _contract("v1-endpoints.json")
    assert manifest["schema_version"] == 1
    assert manifest["protocol_version"] == "1"
    records = {item["name"]: item for item in manifest["endpoints"]}
    implemented = {
        endpoint.name: endpoint
        for endpoint in (
            INGEST,
            QUERY,
            QUERY_PAGE,
            QUERY_SQL,
            GRAPH_RAG,
            REGISTER_CONTEXT,
            schema_page_endpoint("context", SchemaPageRequest()),
            schema_page_endpoint("shape_set", SchemaPageRequest()),
            schema_page_endpoint("ontology", SchemaPageRequest()),
            schema_page_endpoint("projection_set", SchemaPageRequest()),
            UPSERT_SEMANTIC_DOCUMENT,
            semantic_derived_page_endpoint("{id}", SemanticDerivedPageRequest()),
            projection_rows_page_endpoint("{id}", ProjectionRowsPageRequest()),
            UPSERT_MEMORY,
            list_memories(),
            SEARCH_MEMORIES,
            REAP_EXPIRED_MEMORIES,
            delete_memory("{id}"),
            RECORD_MEMORY_FEEDBACK,
            RECORD_REVIEWED_MEMORY_FEEDBACK,
            SEARCH_MEMORY_FEEDBACK,
            get_memory_feedback("{id}"),
            adjudicate_memory_feedback("{id}"),
            get_memory_feedback_adjudication("{id}"),
            search_memory_feedback_adjudications("{id}"),
            CONSOLIDATE_MEMORY,
            get_memory_consolidation("{id}"),
            outbox(),
            ACK_OUTBOX,
            semantic_export("{id}"),
        )
    }
    assert implemented.keys() == records.keys()
    for name, endpoint in implemented.items():
        record = records[name]
        assert endpoint.method == record["method"]
        assert endpoint.body == record["body"]
        assert endpoint.requires_idempotency == record["requires_idempotency"]
        assert endpoint.response == record["response"]
        if "path" in record:
            assert endpoint.path_and_query.split("?", 1)[0] == record["path"]
        else:
            expected = record["path_template"].replace("{id}", "%7Bid%7D")
            assert endpoint.path_and_query.split("?", 1)[0] == expected

    golden = _contract("v1-golden.json")
    outbox_golden = golden["outbox_path"]
    endpoint = outbox(
        consumer=outbox_golden["consumer"],
        after_seq=outbox_golden["after_seq"],
        limit=outbox_golden["limit"],
    )
    assert endpoint.path_and_query == outbox_golden["path_and_query"]
    assert list_memories(agent_id="agent/a").path_and_query == "/v1/memories?agent_id=agent%2Fa"
    assert delete_memory("memory/a?b").path_and_query == "/v1/memories/memory%2Fa%3Fb"
    assert (
        get_memory_feedback("feedback/a?b").path_and_query == "/v1/memory-feedback/feedback%2Fa%3Fb"
    )
    assert adjudicate_memory_feedback("feedback/a?b").path_and_query.endswith(
        "/feedback%2Fa%3Fb/adjudications"
    )
    assert get_memory_feedback_adjudication("feedback/a?b").path_and_query.endswith(
        "/feedback%2Fa%3Fb/adjudication"
    )
    assert search_memory_feedback_adjudications("feedback/a?b").path_and_query.endswith(
        "/feedback%2Fa%3Fb/adjudications/search"
    )
    hold = golden["deletion_hold_paths"]
    deletion = golden["deletion_record_path"]
    assert get_deletion_record(deletion["id"]).path_and_query == deletion["path_and_query"]
    establish = establish_deletion_hold(hold["id"])
    release = release_deletion_hold(hold["id"])
    assert establish.path_and_query == hold["establish"]
    assert release.path_and_query == hold["release"]
    assert establish.requires_approval and release.requires_approval


def test_shared_bearer_credential_oracle() -> None:
    from cogniviumdb.credentials import is_bearer_credential

    contract = _contract("v1-credentials.json")
    assert contract["schema_version"] == 1
    for case in contract["cases"]:
        value = case["value"] * case.get("repeat", 1)
        assert is_bearer_credential(value) is case["valid"], case["name"]


def test_config_is_secure_explicit_and_redacted() -> None:
    config = ClientConfig("https://db.example", "secret-token")
    assert config.base_url == "https://db.example"
    assert not config.trust_env
    assert "secret-token" not in repr(config)
    with pytest.raises(ConfigurationError):
        ClientConfig("http://db.example", "secret-token", allow_insecure_loopback=True)
    local = ClientConfig("http://127.0.0.1:8080/", "secret-token", allow_insecure_loopback=True)
    assert local.base_url == "http://127.0.0.1:8080"
    for invalid in (
        "https://user@db.example",
        "https://db.example/root",
        "https://db.example?",
        "https://db.example#fragment",
        "https://db.example\n",
    ):
        with pytest.raises(ConfigurationError):
            ClientConfig(invalid, "secret-token")
    with pytest.raises(ConfigurationError):
        ClientConfig("https://db.example", "short")

    env = {
        "DATABASE_ORIGIN": "http://localhost:8080",
        "DATABASE_TOKEN": "secret-token",
    }
    loaded = ClientConfig.from_env(
        base_url_variable="DATABASE_ORIGIN",
        token_variable="DATABASE_TOKEN",
        environ=env,
        allow_insecure_loopback=True,
    )
    assert loaded.base_url == "http://localhost:8080"


def test_endpoint_bounds_fail_before_transport() -> None:
    with pytest.raises(InvalidRequestError):
        outbox(limit=0)
    with pytest.raises(InvalidRequestError):
        outbox(after_seq=-1)
    with pytest.raises(InvalidRequestError):
        delete_memory("")
    with pytest.raises(InvalidRequestError):
        get_memory_consolidation("")
    with pytest.raises(InvalidRequestError):
        adjudicate_memory_feedback("")
    with pytest.raises(InvalidRequestError):
        semantic_export("document", maximum_bytes=0)
    with pytest.raises(InvalidRequestError):
        semantic_export("document", format="other")  # type: ignore[arg-type]
