from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    EvidenceBundle,
    InvalidRequestError,
    ProtocolError,
    RequestOptions,
    RequestTooLargeError,
    SemanticExport,
    ServerError,
    TransportRequest,
    TransportResponse,
)
from cogniviumdb.endpoint import QUERY


def _json_response(value: object, *, status: int = 200) -> TransportResponse:
    return TransportResponse(
        status=status,
        headers={
            "content-type": "application/json; charset=utf-8",
            "x-cognivium-protocol-version": "1",
            "x-request-id": "request-1",
        },
        body=json.dumps(value, ensure_ascii=False).encode(),
    )


def _retrieval_bundle(*, with_fact: bool = False) -> dict[str, Any]:
    claim = {
        "id": "claim-1",
        "tenant_id": "tenant-a",
        "subject": "entity:a",
        "predicate": "status",
        "object": {"type": "string", "value": "healthy"},
        "status": "verified",
        "valid_from": 0,
        "valid_to": None,
        "system_from": 7,
        "system_to": None,
        "evidence_ids": ["evidence-1"],
        "confidence": 0.99,
        "text": "healthy",
        "embedding": [1.0, 0.0],
        "observation_id": "observation-1",
        "attributes": {"region": "east"},
        "superseded_by": None,
    }
    return {
        "snapshot_seq": 7,
        "valid_time": 1,
        "facts": [{"claim": claim, "score": 0.75, "channels": ["learned_sparse"]}]
        if with_fact
        else [],
        "evidence": [],
        "conflicts": [],
        "conflict_relations": [],
        "missing_evidence": [],
        "truncated": False,
        "degradation": ["fixture degradation"],
        "trace": {
            "trace_id": "trace-1",
            "snapshot_seq": 7,
            "text_candidates": 1,
            "vector_candidates": 0,
            "sparse_candidates": 1,
            "expanded_candidates": 1,
            "filtered_candidates": 1,
            "elapsed_micros": 42,
            "text_index_generation": 2,
            "vector_index_generation": 3,
            "sparse_index_generation": 4,
            "sparse_index_watermark": 7,
            "graph_index_generation": 5,
            "graph_access_operator": "paged_csr",
            "graph_adjacency_visits": 6,
            "index_degradation_reason": "fixture degradation",
        },
        "future_field": {"preserved": True},
    }


class FakeSyncTransport:
    def __init__(self, responses: list[TransportResponse]) -> None:
        self.responses = responses
        self.requests: list[TransportRequest] = []
        self.closed = False

    def execute(self, request: TransportRequest) -> TransportResponse:
        self.requests.append(request)
        return self.responses.pop(0)

    def close(self) -> None:
        self.closed = True


class FakeAsyncTransport:
    def __init__(self, responses: list[TransportResponse]) -> None:
        self.responses = responses
        self.requests: list[TransportRequest] = []
        self.closed = False

    async def execute(self, request: TransportRequest) -> TransportResponse:
        self.requests.append(request)
        return self.responses.pop(0)

    async def aclose(self) -> None:
        self.closed = True


def _config(**values: Any) -> ClientConfig:
    return ClientConfig(
        "http://127.0.0.1:8080",
        "secret-token",
        allow_insecure_loopback=True,
        **values,
    )


def test_sql_matches_the_fixed_snapshot_contract_for_both_http_clients() -> None:
    contract = json.loads(
        (Path(__file__).resolve().parents[2] / "contract/v1-sql.json").read_text(encoding="utf-8")
    )
    sync = FakeSyncTransport([_json_response(contract["response"])])
    other = FakeAsyncTransport([_json_response(contract["response"])])
    with Client(_config(), transport=sync) as client:
        assert client.query_sql(contract["request"]) == contract["response"]

    async def run() -> None:
        async with AsyncClient(_config(), transport=other) as client:
            assert await client.query_sql(contract["request"]) == contract["response"]

    asyncio.run(run())
    for sent in (sync.requests, other.requests):
        assert len(sent) == 1
        req = sent[0]
        assert req.method == contract["http"]["method"]
        assert req.url.endswith(contract["http"]["path"])
        assert "idempotency-key" not in req.headers
        assert req.body is not None and json.loads(req.body) == contract["request"]


def test_sync_client_headers_bounds_close_and_redaction() -> None:
    transport = FakeSyncTransport([_json_response({"commit_seq": 1})])
    client = Client(_config(), transport=transport)
    result = client.ingest({"subject": "entity:a"}, idempotency_key="ingest-1", timeout=1.0)
    assert result == {"commit_seq": 1}
    request = transport.requests[0]
    assert request.method == "POST"
    assert request.headers["authorization"] == "Bearer secret-token"
    assert request.headers["idempotency-key"] == "ingest-1"
    assert request.headers["x-cognivium-protocol-version"] == "1"
    assert "secret-token" not in repr(request)
    assert "secret-token" not in repr(client)
    client.close()
    assert transport.closed
    with pytest.raises(InvalidRequestError):
        client.query({"cypher": "RETURN 1"})

    small = Client(_config(max_request_bytes=8), transport=FakeSyncTransport([]))
    with pytest.raises(RequestTooLargeError):
        small.query({"cypher": "RETURN 1"})
    with pytest.raises(InvalidRequestError):
        Client(_config(), transport=FakeSyncTransport([])).execute(QUERY)
    with pytest.raises(InvalidRequestError):
        Client(_config(), transport=FakeSyncTransport([])).query({"value": float("nan")})


def test_encrypted_index_surface_preserves_paths_u64_and_idempotency() -> None:
    maximum = (1 << 64) - 1
    responses = [_json_response({"generation": maximum}) for _ in range(6)]
    transport = FakeSyncTransport(responses)
    client = Client(_config(), transport=transport)
    assert (
        client.build_index_generation(
            {"index_id": "claim-fulltext", "provider": "builtin.bm25.paged", "config": {}},
            idempotency_key="build-key",
        )["generation"]
        == maximum
    )
    assert client.active_index_generation("claim/fulltext")["generation"] == maximum
    assert client.index_generation("claim-fulltext", maximum)["generation"] == maximum
    assert (
        client.activate_index_generation(
            "claim-fulltext", {"generation": maximum}, idempotency_key="activate-key"
        )["generation"]
        == maximum
    )
    assert (
        client.rollback_index_generation(
            "claim-fulltext",
            {"target_generation": maximum - 1, "expected_active_generation": maximum},
            idempotency_key="rollback-key",
        )["generation"]
        == maximum
    )
    assert (
        client.reclaim_index_generations(
            "claim-fulltext", {"max_reclaims": 1}, idempotency_key="reclaim-key"
        )["generation"]
        == maximum
    )
    paths = [request.url.removeprefix("http://127.0.0.1:8080") for request in transport.requests]
    assert paths == [
        "/v1/indexes/generations",
        "/v1/indexes/claim%2Ffulltext/active-generation",
        "/v1/indexes/claim-fulltext/generations/18446744073709551615",
        "/v1/indexes/claim-fulltext/activate",
        "/v1/indexes/claim-fulltext/rollback",
        "/v1/indexes/claim-fulltext/reclaim",
    ]
    assert [request.headers.get("idempotency-key") for request in transport.requests] == [
        "build-key",
        None,
        None,
        "activate-key",
        "rollback-key",
        "reclaim-key",
    ]
    with pytest.raises(InvalidRequestError):
        client.index_generation("claim-fulltext", 0)
    with pytest.raises(InvalidRequestError):
        client.active_index_generation("bad\nindex")
    assert len(transport.requests) == 6


def test_async_encrypted_index_surface_uses_same_endpoint_contract() -> None:
    async def scenario() -> None:
        transport = FakeAsyncTransport([_json_response({"state": "ready"})])
        async with AsyncClient(_config(), transport=transport) as client:
            response = await client.build_index_generation(
                {"index_id": "claim-fulltext", "provider": "builtin.bm25.paged"},
                idempotency_key="async-build",
            )
            assert response["state"] == "ready"
        assert transport.requests[0].url.endswith("/v1/indexes/generations")
        assert transport.requests[0].headers["idempotency-key"] == "async-build"

    asyncio.run(scenario())


def test_governance_credentials_share_bounds_and_fail_before_transport() -> None:
    maximum = "a" * (16 * 1024)
    transport = FakeSyncTransport([_json_response({"held": True})])
    client = Client(
        ClientConfig(
            "http://127.0.0.1:8080",
            maximum,
            allow_insecure_loopback=True,
        ),
        transport=transport,
    )
    assert client.establish_deletion_hold("deletion:1:a", maximum, {"reason": "legal"}) == {
        "held": True
    }
    sent = transport.requests[0]
    assert sent.headers["authorization"] == f"Bearer {maximum}"
    assert sent.headers["x-cognivium-approval-authorization"] == f"Bearer {maximum}"
    assert maximum not in repr(sent)

    rejected = FakeSyncTransport([])
    invalid = Client(_config(), transport=rejected)
    with pytest.raises(InvalidRequestError, match="portable alphabet"):
        invalid.release_deletion_hold("deletion:1:a", "approval=token", {"reason": "done"})
    assert rejected.requests == []


def test_async_governance_helper_uses_the_same_private_header() -> None:
    async def scenario() -> None:
        transport = FakeAsyncTransport([_json_response({"held": False})])
        client = AsyncClient(_config(), transport=transport)
        value = await client.release_deletion_hold(
            "deletion:1:a", "approval-token", {"reason": "done"}
        )
        assert value == {"held": False}
        assert (
            transport.requests[0].headers["x-cognivium-approval-authorization"]
            == "Bearer approval-token"
        )

    asyncio.run(scenario())


def test_deletion_record_helper_is_a_plain_authenticated_read() -> None:
    transport = FakeSyncTransport([_json_response({"revision": 7, "hold": None})])
    client = Client(_config(), transport=transport)
    assert client.get_deletion_record("deletion:1:a") == {"revision": 7, "hold": None}
    sent = transport.requests[0]
    assert sent.method == "GET"
    assert sent.url.endswith("/v1/resources/deletions/deletion:1:a")
    assert "x-cognivium-approval-authorization" not in sent.headers


def test_memory_ttl_reaper_sends_a_required_idempotency_key() -> None:
    transport = FakeSyncTransport(
        [
            _json_response(
                {
                    "batch_id": "batch-1",
                    "request_digest": "request-digest",
                    "candidate_digest": "candidate-digest",
                    "cutoff": 100,
                    "scanned": 2,
                    "reaped": 1,
                    "concurrent_skips": 1,
                    "commit_seq": 10,
                    "last_commit_seq": 10,
                    "next_after": {"expires_at": 100, "memory_id": "memory-1"},
                    "deadline_exhausted": False,
                    "idempotent_replay": False,
                }
            )
        ]
    )
    client = Client(_config(), transport=transport)
    result = client.reap_expired_memories(
        {"cutoff": 123, "max_items": 2, "deadline_ms": 1000},
        idempotency_key="ttl-batch-7",
    )
    assert result.commit_seq == 10
    assert result.reaped == 1
    request = transport.requests[0]
    assert request.method == "POST"
    assert request.url.endswith("/v1/memories/maintenance/reap-expired")
    assert request.headers["idempotency-key"] == "ttl-batch-7"
    assert json.loads((request.body or b"").decode()) == {
        "cutoff": 123,
        "max_items": 2,
        "deadline_ms": 1000,
    }

    with pytest.raises(InvalidRequestError, match="idempotency key"):
        Client(_config(), transport=FakeSyncTransport([])).reap_expired_memories(
            {"max_items": 1}, idempotency_key=""
        )


def test_server_error_preserves_unknown_fields_without_rendering_message() -> None:
    golden_path = Path(__file__).resolve().parents[2] / "contract" / "v1-golden.json"
    golden: Mapping[str, Any] = json.loads(golden_path.read_text(encoding="utf-8"))
    failure = golden["server_error"]
    transport = FakeSyncTransport([_json_response(failure["body"], status=failure["status"])])
    client = Client(_config(), transport=transport)
    with pytest.raises(ServerError) as caught:
        client.query({"cypher": "RETURN 1"})
    error = caught.value
    assert error.code == "STORAGE_BACKPRESSURE"
    assert error.retryable
    assert error.details == {"class": "interactive"}
    assert error.raw["future_field"] == "must be preserved in raw body"
    assert "设备繁忙" not in str(error)
    assert "future_field" not in repr(error)


def test_protocol_and_binary_export_proofs_are_fail_closed() -> None:
    missing_version = TransportResponse(200, {"content-type": "application/json"}, b"{}")
    with pytest.raises(ProtocolError):
        Client(_config(), transport=FakeSyncTransport([missing_version])).query(
            {"cypher": "RETURN 1"}
        )

    body = b"<urn:a> <urn:b> <urn:c> .\n"
    headers = {
        "content-type": "application/n-quads",
        "content-length": str(len(body)),
        "x-cognivium-protocol-version": "1",
        "x-cognivium-export-profile": "safe-v1",
        "x-cognivium-dataset-digest": "blake3:dataset",
        "x-cognivium-content-digest": "blake3:content",
        "x-cognivium-context-hash": "blake3:context",
        "x-cognivium-document-version": "2",
        "x-cognivium-snapshot-seq": "7",
        "x-cognivium-context-generation": "3",
    }
    transport = FakeSyncTransport([TransportResponse(200, headers, body)])
    export = Client(_config(), transport=transport).semantic_export("document/a", format="n_quads")
    assert isinstance(export, SemanticExport)
    assert export.content == body
    assert export.snapshot_seq == 7
    assert "document%2Fa" in transport.requests[0].url

    damaged = dict(headers)
    damaged["content-length"] = str(len(body) + 1)
    with pytest.raises(ProtocolError):
        Client(
            _config(), transport=FakeSyncTransport([TransportResponse(200, damaged, body)])
        ).semantic_export("document/a", format="n_quads")


def test_sync_query_iterator_is_bounded_and_uses_opaque_continuation() -> None:
    continuation = "00000000-0000-0000-0000-000000000001"
    transport = FakeSyncTransport(
        [
            _json_response(
                {"rows": [{"id": "a"}], "continuation": continuation, "complete": False}
            ),
            _json_response({"rows": [{"id": "b"}], "continuation": None, "complete": True}),
        ]
    )
    client = Client(_config(), transport=transport)
    rows = list(
        client.iter_query_rows(
            {"cypher": "MATCH (c:Claim) RETURN c.id LIMIT 2"},
            page_rows=1,
            max_pages=2,
            max_rows=2,
        )
    )
    assert rows == [{"id": "a"}, {"id": "b"}]
    first = json.loads((transport.requests[0].body or b"").decode())
    second = json.loads((transport.requests[1].body or b"").decode())
    assert first["page_rows"] == 1
    assert second == {"continuation": continuation}

    repeated = FakeSyncTransport(
        [
            _json_response({"rows": [], "continuation": continuation, "complete": False}),
            _json_response({"rows": [], "continuation": continuation, "complete": False}),
        ]
    )
    with pytest.raises(ProtocolError):
        list(
            Client(_config(), transport=repeated).iter_query_rows(
                {"cypher": "RETURN 1"}, max_pages=2
            )
        )

    with pytest.raises(InvalidRequestError):
        list(
            Client(_config(), transport=FakeSyncTransport([])).iter_query_rows({}, total_timeout=0)
        )


def test_async_client_uses_the_same_contract_and_closes() -> None:
    async def scenario() -> None:
        transport = FakeAsyncTransport([_json_response(_retrieval_bundle())])
        async with AsyncClient(_config(), transport=transport) as client:
            value = await client.graph_rag(
                query="disk pressure", max_candidates=25, max_index_work=4096, mode="best_effort"
            )
            assert isinstance(value, EvidenceBundle)
            assert value.trace.sparse_index_generation == 4
            request_body = json.loads((transport.requests[0].body or b"").decode())
            assert request_body["mode"] == "best_effort"
            assert request_body["max_candidates"] == 25
            assert request_body["max_index_work"] == 4096
        assert transport.closed

        continuation = "00000000-0000-0000-0000-000000000002"
        pages = FakeAsyncTransport(
            [
                _json_response({"rows": [1], "continuation": continuation, "complete": False}),
                _json_response({"rows": [2], "continuation": None, "complete": True}),
            ]
        )
        async with AsyncClient(_config(), transport=pages) as client:
            rows = [
                row
                async for row in client.iter_query_rows(
                    {"cypher": "RETURN 1"}, page_rows=1, max_pages=2, max_rows=2
                )
            ]
            assert rows == [1, 2]

        ttl = FakeAsyncTransport(
            [
                _json_response(
                    {
                        "batch_id": "batch-1",
                        "request_digest": "request-digest",
                        "candidate_digest": "candidate-digest",
                        "cutoff": 100,
                        "scanned": 2,
                        "reaped": 1,
                        "concurrent_skips": 1,
                        "commit_seq": 10,
                        "last_commit_seq": 10,
                        "next_after": {"expires_at": 100, "memory_id": "memory-1"},
                        "deadline_exhausted": False,
                        "idempotent_replay": False,
                    }
                )
            ]
        )
        async with AsyncClient(_config(), transport=ttl) as client:
            await client.reap_expired_memories({"max_items": 1}, idempotency_key="ttl-async-8")
            assert ttl.requests[0].headers["idempotency-key"] == "ttl-async-8"

    asyncio.run(scenario())


def test_graph_rag_returns_typed_provenance_and_rejects_malformed_shapes() -> None:
    bundle = _retrieval_bundle(with_fact=True)
    transport = FakeSyncTransport([_json_response(bundle)])
    client = Client(_config(), transport=transport)
    parsed = client.graph_rag(query="healthy")
    assert json.loads(transport.requests[0].body or b"{}")["max_index_work"] == 1_000_000
    assert isinstance(parsed, EvidenceBundle)
    assert parsed.facts[0].claim.object.value == "healthy"
    assert parsed.facts[0].channels == ("learned_sparse",)
    assert parsed.trace.sparse_candidates == 1
    assert parsed.trace.sparse_index_generation == 4
    assert parsed.trace.sparse_index_watermark == 7
    assert parsed.raw["future_field"] == {"preserved": True}

    malformed = _retrieval_bundle()
    malformed["trace"] = {**malformed["trace"], "snapshot_seq": True}
    with pytest.raises(ProtocolError, match="snapshot_seq"):
        Client(_config(), transport=FakeSyncTransport([_json_response(malformed)])).graph_rag(
            query="healthy"
        )

    non_finite = _json_response(_retrieval_bundle()).body.replace(
        b'"elapsed_micros": 42', b'"elapsed_micros": NaN'
    )
    with pytest.raises(ProtocolError):
        Client(
            _config(),
            transport=FakeSyncTransport(
                [
                    TransportResponse(
                        200,
                        {
                            "content-type": "application/json",
                            "x-cognivium-protocol-version": "1",
                        },
                        non_finite,
                    )
                ]
            ),
        ).graph_rag(query="healthy")


def test_request_options_redacts_approval_credential() -> None:
    options = RequestOptions(approval_bearer_token="approval-secret")
    assert "approval-secret" not in repr(options)
    assert "[REDACTED]" in repr(options)
