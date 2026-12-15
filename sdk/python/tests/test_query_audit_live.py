"""Explicit process consumer for signed Query audit pages."""

from __future__ import annotations

import asyncio
import os

import pytest

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    ProtocolError,
    QueryAuditReadRequest,
    ServerError,
)

BASE_URL = os.getenv("COGNIVIUM_PY_QUERY_AUDIT_BASE_URL")


def _config(token: str) -> ClientConfig:
    assert BASE_URL is not None
    return ClientConfig(BASE_URL, token, allow_insecure_loopback=BASE_URL.startswith("http://"))


@pytest.mark.skipif(not BASE_URL, reason="requires explicit signed Query audit router")
def test_live_signed_query_audit_sync_and_async() -> None:
    auditor = os.environ["COGNIVIUM_PY_QUERY_AUDIT_TOKEN"]
    request = QueryAuditReadRequest(max_rows=1)
    with Client(_config(auditor)) as client:
        first = client.query_audit_history(request, "tenant-a")
        assert len(first.entries) == 1 and first.next_after_seq is not None
        assert first.entries[0].page.rule_stamp.generation == 1
        second_request = QueryAuditReadRequest(
            through_seq=first.through_seq, after_seq=first.next_after_seq, max_rows=1
        )
        second = client.query_audit_history(second_request, "tenant-a")
        assert len(second.entries) == 1 and second.next_after_seq is not None
        assert second.entries[0].audit.commit_seq > first.entries[0].audit.commit_seq
        assert second.entries[0].page.rule_stamp == first.entries[0].page.rule_stamp
        terminal = client.query_audit_history(
            QueryAuditReadRequest(
                through_seq=first.through_seq, after_seq=second.next_after_seq, max_rows=1
            ),
            "tenant-a",
        )
        assert terminal.entries == () and terminal.next_after_seq is None
        with pytest.raises(ProtocolError):
            client.query_audit_history(request, "tenant-b")
    with Client(_config(os.environ["COGNIVIUM_PY_QUERY_AUDIT_FOREIGN_TOKEN"])) as foreign:
        page = foreign.query_audit_history(QueryAuditReadRequest(max_rows=1), "tenant-b")
        assert page.entries == ()
    with Client(_config(os.environ["COGNIVIUM_PY_QUERY_AUDIT_READER_TOKEN"])) as reader:
        with pytest.raises(ServerError) as failure:
            reader.query_audit_history(QueryAuditReadRequest(max_rows=1), "tenant-a")
        assert failure.value.status == 403

    async def async_read() -> None:
        async with AsyncClient(_config(auditor)) as client:
            first = await client.query_audit_history(request, "tenant-a")
            assert len(first.entries) == 1 and first.next_after_seq is not None
            second = await client.query_audit_history(
                QueryAuditReadRequest(
                    through_seq=first.through_seq, after_seq=first.next_after_seq, max_rows=1
                ),
                "tenant-a",
            )
            assert len(second.entries) == 1 and second.entries[0].page.rule_stamp.generation == 1

    asyncio.run(async_read())
