from __future__ import annotations

import asyncio
import json
import os
import time

import pytest

from cogniviumdb import AsyncClient, Client, ClientConfig, QueryAuditReadRequest

BASE_URL = os.getenv("COGNIVIUM_CLIENT_E2E_BASE_URL")
TOKEN = os.getenv("COGNIVIUM_CLIENT_E2E_TOKEN")
REVIEWER_TOKEN = os.getenv("COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN")
EXPECTED_SUBJECT = os.getenv("COGNIVIUM_CLIENT_E2E_SUBJECT", "client-sdk-e2e")


@pytest.mark.skipif(not BASE_URL or not TOKEN, reason="requires a live CogniviumDB service")
def test_live_service_sync_and_async_contract() -> None:
    assert BASE_URL is not None
    assert TOKEN is not None
    config = ClientConfig(
        BASE_URL,
        TOKEN,
        allow_insecure_loopback=BASE_URL.startswith("http://"),
        server_ca_file=os.getenv("COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE"),
        client_certificate_file=os.getenv("COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE"),
        client_private_key_file=os.getenv("COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE"),
        server_name=os.getenv("COGNIVIUM_CLIENT_E2E_SERVER_NAME"),
    )
    observation = {
        "subject": "entity:python-sdk",
        "predicate": "status",
        "object": {"type": "string", "value": "healthy"},
        "valid_from": 0,
        "valid_to": None,
        "confidence": 0.99,
        "evidence": {
            "artifact_uri": "urn:python-sdk:e2e",
            "content_hash": "sha256:python-sdk-e2e",
            "locator": "row:1",
            "trust": 0.99,
        },
        "embedding": [1.0, 0.0],
        "text": "python sdk healthy",
    }
    with Client(config) as client:
        audit = client.query_audit_history(QueryAuditReadRequest(), "tenant-client-e2e")
        assert audit.entries == () and audit.next_after_seq is None
        committed = client.ingest(observation, idempotency_key="python-sdk-e2e-ingest")
        assert committed["commitSeq"] >= 1
        bundle = client.graph_rag(query="python sdk", query_vector=(1.0, 0.0), max_candidates=10)
        assert bundle.facts
        rows = list(
            client.iter_query_rows(
                {"cypher": "MATCH (c:Claim) RETURN c.id LIMIT 10"},
                page_rows=1,
                max_pages=10,
                max_rows=10,
            )
        )
        assert rows
        memory = client.upsert_memory(
            {
                "id": "sdk-python-memory",
                "kind": "episodic",
                "agent_id": "sdk-python-agent",
                "content": {"result": "ok"},
                "source_digest": "sha256:python-sdk-memory",
            },
            idempotency_key="python-sdk-e2e-memory",
        )
        assert memory.id == "sdk-python-memory"
        second_memory = client.upsert_memory(
            {
                "id": "sdk-python-memory-second",
                "kind": "episodic",
                "agent_id": "sdk-python-agent",
                "content": {"result": "independently confirmed"},
                "text": "python sdk independent confirmation",
                "source_digest": "sha256:python-sdk-memory-second",
            },
            idempotency_key="python-sdk-e2e-memory-second",
        )
        assert second_memory.id == "sdk-python-memory-second"
        memories = client.list_memories(agent_id="sdk-python-agent")
        assert [record.id for record in memories] == [
            "sdk-python-memory",
            "sdk-python-memory-second",
        ]
        searched = client.search_memories({"agent_id": "sdk-python-agent"})
        assert searched.records[0].id == "sdk-python-memory"

        ordinary_request = {
            "target": {
                "target_type": "memory",
                "memory_id": "sdk-python-memory",
                "version": 1,
            },
            "actor_kind": "user",
            "signal": "helpful",
            "reason": "python sdk caller confirmed the result",
        }
        ordinary = client.record_memory_feedback(
            ordinary_request,
            idempotency_key="python-sdk-e2e-feedback-ordinary",
        )
        ordinary_record = client.get_memory_feedback(ordinary.id)
        assert ordinary_record.actor_subject == EXPECTED_SUBJECT
        assert ordinary_record.authority == "authenticated"
        reviewed_request = {
            "target": {
                "target_type": "memory",
                "memory_id": "sdk-python-memory-second",
                "version": 1,
            },
            "actor_kind": "reviewer",
            "signal": "correct",
            "reason": "python sdk reviewer independently confirmed the result",
        }
        reviewed = client.record_reviewed_memory_feedback(
            reviewed_request,
            idempotency_key="python-sdk-e2e-feedback-reviewed",
        )
        reviewed_record = client.get_memory_feedback(reviewed.id)
        assert reviewed_record.actor_subject == EXPECTED_SUBJECT
        assert reviewed_record.authority == "reviewed"
        ordinary_search = client.search_memory_feedback(
            {"target": ordinary_request["target"], "limit": 10, "deadline_ms": 1000}
        )
        assert [record.id for record in ordinary_search.records] == [ordinary.id]

        consolidation_request = {
            "id": "sdk-python-lesson",
            "mode": "derive_lesson",
            "source_memories": [
                {"memory_id": "sdk-python-memory", "version": 1},
                {"memory_id": "sdk-python-memory-second", "version": 1},
            ],
            "agent_id": "sdk-python-agent",
            "content": {"lesson": "independent feedback confirms the Python workflow"},
            "text": "python sdk durable lesson",
            "deadline_ms": 5000,
        }
        consolidation = client.consolidate_memory(
            consolidation_request,
            idempotency_key="python-sdk-e2e-consolidation",
        )
        replay = client.consolidate_memory(
            consolidation_request,
            idempotency_key="python-sdk-e2e-consolidation",
        )
        assert replay.id == consolidation.id
        assert replay.version == consolidation.version
        assert replay.commit_seq == consolidation.commit_seq
        assert replay.idempotent_replay is True
        proof = client.get_memory_consolidation(consolidation.id)
        assert proof.target_memory_id == "sdk-python-lesson"
        assert [dict(ref.raw) for ref in proof.source_memories] == consolidation_request[
            "source_memories"
        ]
        assert set(proof.feedback_ids) == {ordinary.id, reviewed.id}
        derived = client.search_memories({"agent_id": "sdk-python-agent", "text": "durable lesson"})
        assert [record.id for record in derived.records] == ["sdk-python-lesson"]
        assert derived.records[0].kind == "reflective"
        assert derived.records[0].derivation is not None
        assert derived.records[0].derivation.consolidation_id == consolidation.id
        if REVIEWER_TOKEN is not None:
            reviewer_config = ClientConfig(
                BASE_URL,
                REVIEWER_TOKEN,
                allow_insecure_loopback=BASE_URL.startswith("http://"),
                server_ca_file=os.getenv("COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE"),
                client_certificate_file=os.getenv("COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE"),
                client_private_key_file=os.getenv("COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE"),
                server_name=os.getenv("COGNIVIUM_CLIENT_E2E_SERVER_NAME"),
            )
            with Client(reviewer_config) as reviewer:
                adjudication = reviewer.adjudicate_memory_feedback(
                    ordinary.id,
                    {
                        "disposition": "invalidated",
                        "expected_revision": 0,
                        "expected_revision_commit_seq": ordinary.commit_seq,
                        "reason": "Python SDK independent review",
                        "deadline_ms": 5000,
                    },
                    idempotency_key="python-sdk-e2e-feedback-adjudication",
                )
            current = client.get_memory_feedback_adjudication(ordinary.id)
            assert current.adjudication_id == adjudication.id
            assert current.disposition == "invalidated"
            history = client.search_memory_feedback_adjudications(
                ordinary.id, {"limit": 1, "deadline_ms": 5000}
            )
            assert [record.id for record in history.records] == [adjudication.id]
        expiry = time.time_ns() // 1_000_000 + 5_000
        client.upsert_memory(
            {
                "id": "sdk-python-expired",
                "kind": "working",
                "agent_id": "sdk-python-ttl",
                "content": {"retention": "expired"},
                "source_digest": "sha256:" + "01" * 32,
                "expires_at": expiry,
            },
            idempotency_key="python-sdk-e2e-expired",
            timeout=2.0,
        )
        wait_deadline = time.monotonic() + 10.0
        while time.time_ns() // 1_000_000 <= expiry:
            assert time.monotonic() < wait_deadline, "TTL fixture wall clock did not reach expiry"
            time.sleep(0.05)
        ttl = client.reap_expired_memories(
            {"cutoff": expiry, "max_items": 100, "deadline_ms": 5000},
            idempotency_key="python-sdk-e2e-reap",
        )
        assert ttl.reaped == 1
        assert ttl.last_commit_seq == ttl.commit_seq
        assert not ttl.idempotent_replay
        ttl_replay = client.reap_expired_memories(
            {"cutoff": expiry, "max_items": 100, "deadline_ms": 5000},
            idempotency_key="python-sdk-e2e-reap",
        )
        assert ttl_replay.idempotent_replay
        assert ttl_replay.batch_id == ttl.batch_id
        deleted = client.delete_memory(
            "sdk-python-memory",
            {"expected_version": memory.version, "reason": "SDK lifecycle"},
            idempotency_key="python-sdk-e2e-delete",
        )
        assert deleted.version == memory.version + 1
        assert all(
            record.id != memory.id for record in client.list_memories(agent_id="sdk-python-agent")
        )
        assert client.outbox(limit=10)
        context = client.register_context(
            {
                "context_id": "urn:cognivium:context:python-sdk:v1",
                "document": {"@context": {"label": "urn:python-sdk:label"}},
                "actor": "python-sdk-e2e",
            },
            idempotency_key="python-sdk-e2e-context",
        )
        document = client.upsert_semantic_document(
            {
                "id": "python-sdk-semantic-document",
                "context_hash": context["resource_id"],
                "document": {"@id": "urn:python-sdk:subject", "label": "healthy"},
                "deadline_ms": 1000,
            },
            idempotency_key="python-sdk-e2e-semantic-document",
        )
        assert document["commit_seq"] >= committed["commitSeq"]
        compacted = client.semantic_export("python-sdk-semantic-document")
        assert compacted.media_type == "application/ld+json"
        assert json.loads(compacted.content)["label"] == "healthy"
        nquads = client.semantic_export("python-sdk-semantic-document", format="n_quads")
        assert nquads.media_type == "application/n-quads"
        assert b"urn:python-sdk:label" in nquads.content

    async def async_read() -> None:
        async with AsyncClient(config) as client:
            audit = await client.query_audit_history(QueryAuditReadRequest(), "tenant-client-e2e")
            assert audit.entries == () and audit.next_after_seq is None
            bundle = await client.graph_rag(query="python sdk", max_candidates=10)
            assert bundle.facts
            feedback = await client.get_memory_feedback(reviewed.id)
            assert feedback.authority == "reviewed"
            searched = await client.search_memory_feedback(
                {"target": reviewed_request["target"], "limit": 10, "deadline_ms": 1000}
            )
            assert [record.id for record in searched.records] == [reviewed.id]
            durable_proof = await client.get_memory_consolidation(consolidation.id)
            assert durable_proof.proof_digest == proof.proof_digest

    asyncio.run(async_read())
