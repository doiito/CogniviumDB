from __future__ import annotations

import time
from collections.abc import AsyncIterator, Mapping
from types import TracebackType
from typing import Any, Literal

from ._core import RequestOptions, decode_response, prepare_encoded_request, prepare_request
from ._exact_json import load_exact_json
from .config import ClientConfig
from .endpoint import (
    ACK_OUTBOX,
    BUILD_INDEX_GENERATION,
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
    Endpoint,
    activate_index_generation,
    active_index_generation,
    adjudicate_memory_feedback,
    delete_memory,
    establish_deletion_hold,
    get_deletion_record,
    get_memory_consolidation,
    get_memory_feedback,
    get_memory_feedback_adjudication,
    index_generation,
    list_memories,
    outbox,
    reclaim_index_generations,
    release_deletion_hold,
    rollback_index_generation,
    search_memory_feedback_adjudications,
    semantic_export,
)
from .errors import ConfigurationError, InvalidRequestError, ProtocolError
from .memory import (
    parse_managed_write_response,
    parse_memory_consolidation_record,
    parse_memory_feedback_adjudication_search_response,
    parse_memory_feedback_adjudication_state,
    parse_memory_feedback_record,
    parse_memory_feedback_search_response,
    parse_memory_list,
    parse_memory_search_response,
    parse_memory_ttl_reap_response,
)
from .memory_models import (
    ManagedWriteResponse,
    MemoryConsolidationRecord,
    MemoryFeedbackAdjudicationSearchResponse,
    MemoryFeedbackAdjudicationState,
    MemoryFeedbackRecord,
    MemoryFeedbackSearchResponse,
    MemoryRecord,
    MemorySearchResponse,
    MemoryTtlReapResponse,
)
from .models import ApiResponse, EvidenceBundle, JsonObject, RetrievalMode, SemanticExport
from .pagination import (
    QueryPageExecution,
    parse_query_page,
    remaining_page_time,
    validate_iterator_limits,
)
from .query_audit import (
    QueryAuditReadPage,
    QueryAuditReadRequest,
    decode_query_audit,
    query_audit_endpoint,
    validate_expected_tenant,
)
from .retention import (
    generation_endpoint,
    generations_endpoint,
    parse_health,
    parse_metadata,
    parse_page,
    read_endpoint,
)
from .retention_catch_up import (
    command as catch_command,
)
from .retention_catch_up import (
    decode as catch_decode,
)
from .retention_catch_up import (
    parse_cancel as catch_parse_cancel,
)
from .retention_catch_up import (
    parse_refresh as catch_parse_refresh,
)
from .retention_catch_up import (
    parse_session as catch_parse_session,
)
from .retention_catch_up import (
    parse_switch as catch_parse_switch,
)
from .retention_catch_up_models import (
    RetentionCatchUpCancelled,
    RetentionCatchUpRequest,
    RetentionCatchUpResponse,
    RetentionCatchUpSessionRequest,
    RetentionCatchUpSessionResponse,
    RetentionCatchUpSessionSwitchRequest,
)
from .retention_contract import validate_timeout
from .retention_models import (
    RetentionGenerationMetadata,
    RetentionGenerationsRequest,
    RetentionGenerationsResponse,
    RetentionHealthResponse,
    RetentionReadRequest,
)
from .retention_reclamation import TerminalCommand, decode_reclamation, terminal_command
from .retention_reclamation_models import (
    RetentionDiscardFailedRequest,
    RetentionReclaimRequest,
    RetentionReclamationPlanRequest,
    RetentionReclamationPlanResponse,
    RetentionTerminalHttpResponse,
)
from .retention_reclamation_plan import parse_plan, plan_command
from .retention_reclamation_terminal import parse_terminal
from .retention_scrub import decode_scrub, prepare_scrub, scrub_command
from .retention_scrub_models import RetentionScrubRequest, RetentionScrubResponse
from .retention_switch import switch_command
from .retention_write import (
    build_command,
    decode_write,
    fail_command,
    prepare_write,
    register_command,
)
from .retention_write_models import (
    RetentionBuildRequest,
    RetentionFailRequest,
    RetentionRegisterRequest,
    RetentionSwitchRequest,
    RetentionWriteResponse,
)
from .retrieval import parse_evidence_bundle
from .schema_page import (
    SchemaCatalogKind,
    SchemaCatalogPage,
    SchemaPageRequest,
    decode_schema_page,
    schema_page_endpoint,
)
from .semantic_page import (
    ProjectionRowsPage,
    ProjectionRowsPageRequest,
    SemanticDerivedPage,
    SemanticDerivedPageRequest,
    decode_projection_rows_page,
    decode_semantic_derived_page,
    projection_rows_page_endpoint,
    semantic_derived_page_endpoint,
)
from .transport import AsyncTransport, HttpxAsyncTransport


class AsyncClient:
    def __init__(self, config: ClientConfig, *, transport: AsyncTransport | None = None) -> None:
        if transport is not None and config.tls_configured:
            raise ConfigurationError(
                "built-in TLS material cannot be combined with a custom transport"
            )
        self._config = config
        self._transport = transport if transport is not None else HttpxAsyncTransport(config)
        self._closed = False

    def __repr__(self) -> str:
        return f"AsyncClient(config={self._config!r}, closed={self._closed!r})"

    async def __aenter__(self) -> AsyncClient:
        self._ensure_open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if not self._closed:
            await self._transport.aclose()
            self._closed = True

    async def execute(
        self,
        endpoint: Endpoint,
        *,
        body: Mapping[str, Any] | None = None,
        options: RequestOptions | None = None,
    ) -> ApiResponse | SemanticExport:
        self._ensure_open()
        request = prepare_request(self._config, endpoint, body, options or RequestOptions())
        return decode_response(self._config, endpoint, await self._transport.execute(request))

    async def retention_generations(
        self,
        request: RetentionGenerationsRequest | None = None,
        *,
        timeout: float | None = None,
    ) -> RetentionGenerationsResponse:
        request = RetentionGenerationsRequest() if request is None else request
        return parse_page(
            await self._retention_json(generations_endpoint(request), timeout), request
        )

    async def retention_generation(
        self,
        generation: int,
        request: RetentionReadRequest | None = None,
        *,
        timeout: float | None = None,
    ) -> RetentionGenerationMetadata:
        request = RetentionReadRequest() if request is None else request
        return parse_metadata(
            await self._retention_json(generation_endpoint(generation, request), timeout),
            generation,
        )

    async def retention_health(
        self,
        request: RetentionReadRequest | None = None,
        *,
        timeout: float | None = None,
    ) -> RetentionHealthResponse:
        request = RetentionReadRequest() if request is None else request
        return parse_health(await self._retention_json(read_endpoint(request), timeout))

    async def _retention_json(self, endpoint: Endpoint, timeout: float | None) -> Any:
        self._ensure_open()
        request = prepare_request(self._config, endpoint, None, RequestOptions(timeout=timeout))
        result = decode_response(
            self._config,
            endpoint,
            await self._transport.execute(request),
            decode_success=load_exact_json,
        )
        if not isinstance(result, ApiResponse):
            raise ProtocolError("retention endpoint returned bytes")
        return result.value

    async def query_audit_history(
        self,
        request: QueryAuditReadRequest,
        expected_tenant: str,
        *,
        timeout: float | None = None,
    ) -> QueryAuditReadPage:
        self._ensure_open()
        validate_expected_tenant(expected_tenant)
        endpoint = query_audit_endpoint(request)
        prepared = prepare_request(self._config, endpoint, None, RequestOptions(timeout=timeout))
        return decode_query_audit(
            self._config,
            endpoint,
            await self._transport.execute(prepared),
            request,
            expected_tenant,
        )

    async def schema_page(
        self,
        kind: SchemaCatalogKind,
        request: SchemaPageRequest | None = None,
        *,
        timeout: float | None = None,
    ) -> SchemaCatalogPage:
        self._ensure_open()
        request = SchemaPageRequest() if request is None else request
        endpoint = schema_page_endpoint(kind, request)
        prepared = prepare_request(self._config, endpoint, None, RequestOptions(timeout=timeout))
        return decode_schema_page(
            self._config,
            endpoint,
            await self._transport.execute(prepared),
            kind,
            request,
        )

    async def context_page(
        self, request: SchemaPageRequest | None = None, *, timeout: float | None = None
    ) -> SchemaCatalogPage:
        return await self.schema_page("context", request, timeout=timeout)

    async def shape_set_page(
        self, request: SchemaPageRequest | None = None, *, timeout: float | None = None
    ) -> SchemaCatalogPage:
        return await self.schema_page("shape_set", request, timeout=timeout)

    async def ontology_page(
        self, request: SchemaPageRequest | None = None, *, timeout: float | None = None
    ) -> SchemaCatalogPage:
        return await self.schema_page("ontology", request, timeout=timeout)

    async def projection_set_page(
        self, request: SchemaPageRequest | None = None, *, timeout: float | None = None
    ) -> SchemaCatalogPage:
        return await self.schema_page("projection_set", request, timeout=timeout)

    async def semantic_derived_page(
        self,
        document_id: str,
        request: SemanticDerivedPageRequest | None = None,
        *,
        timeout: float | None = None,
    ) -> SemanticDerivedPage:
        self._ensure_open()
        request = SemanticDerivedPageRequest() if request is None else request
        endpoint = semantic_derived_page_endpoint(document_id, request)
        prepared = prepare_request(self._config, endpoint, None, RequestOptions(timeout=timeout))
        return decode_semantic_derived_page(
            self._config,
            endpoint,
            await self._transport.execute(prepared),
            document_id,
            request,
        )

    async def projection_rows_page(
        self,
        projection_set_id: str,
        request: ProjectionRowsPageRequest | None = None,
        *,
        timeout: float | None = None,
    ) -> ProjectionRowsPage:
        self._ensure_open()
        request = ProjectionRowsPageRequest() if request is None else request
        endpoint = projection_rows_page_endpoint(projection_set_id, request)
        prepared = prepare_request(self._config, endpoint, None, RequestOptions(timeout=timeout))
        return decode_projection_rows_page(
            self._config,
            endpoint,
            await self._transport.execute(prepared),
            projection_set_id,
            request,
        )

    async def catch_up_retention_generation(
        self,
        request: RetentionCatchUpRequest,
        *,
        timeout: float | None = None,
    ) -> RetentionCatchUpSessionResponse:
        self._ensure_open()
        command = catch_command("prepare", request)
        validate_timeout(timeout)
        prepared = prepare_encoded_request(
            self._config, command[0], command[1], RequestOptions(timeout=timeout)
        )
        response = await self._transport.execute(prepared)
        return catch_decode(
            self._config, command[0], response, lambda body: catch_parse_session(body, request)
        )

    async def retention_catch_up_status(
        self,
        request: RetentionCatchUpSessionRequest,
        *,
        timeout: float | None = None,
    ) -> RetentionCatchUpSessionResponse:
        self._ensure_open()
        command = catch_command("status", request)
        validate_timeout(timeout)
        prepared = prepare_encoded_request(
            self._config, command[0], command[1], RequestOptions(timeout=timeout)
        )
        response = await self._transport.execute(prepared)
        return catch_decode(
            self._config, command[0], response, lambda body: catch_parse_session(body, request)
        )

    async def advance_retention_catch_up_session(
        self,
        request: RetentionCatchUpSessionRequest,
        *,
        timeout: float | None = None,
    ) -> RetentionCatchUpSessionResponse:
        self._ensure_open()
        command = catch_command("advance", request)
        validate_timeout(timeout)
        prepared = prepare_encoded_request(
            self._config, command[0], command[1], RequestOptions(timeout=timeout)
        )
        response = await self._transport.execute(prepared)
        return catch_decode(
            self._config, command[0], response, lambda body: catch_parse_session(body, request)
        )

    async def activate_retention_catch_up_session(
        self,
        request: RetentionCatchUpSessionSwitchRequest,
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> RetentionWriteResponse:
        self._ensure_open()
        command = catch_command("activate", request)
        prepared = prepare_write(self._config, command, idempotency_key, timeout)
        response = await self._transport.execute(prepared)
        return catch_decode(
            self._config, command[0], response, lambda body: catch_parse_switch(body, request)
        )

    async def rollback_retention_catch_up_session(
        self,
        request: RetentionCatchUpSessionSwitchRequest,
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> RetentionWriteResponse:
        self._ensure_open()
        command = catch_command("rollback", request)
        prepared = prepare_write(self._config, command, idempotency_key, timeout)
        response = await self._transport.execute(prepared)
        return catch_decode(
            self._config, command[0], response, lambda body: catch_parse_switch(body, request)
        )

    async def refresh_retention_catch_up_session(
        self,
        request: RetentionCatchUpSessionRequest,
        *,
        timeout: float | None = None,
    ) -> RetentionCatchUpResponse:
        self._ensure_open()
        command = catch_command("refresh", request)
        validate_timeout(timeout)
        prepared = prepare_encoded_request(
            self._config, command[0], command[1], RequestOptions(timeout=timeout)
        )
        response = await self._transport.execute(prepared)
        return catch_decode(self._config, command[0], response, catch_parse_refresh)

    async def cancel_retention_catch_up_session(
        self,
        request: RetentionCatchUpSessionRequest,
        *,
        timeout: float | None = None,
    ) -> RetentionCatchUpCancelled:
        self._ensure_open()
        command = catch_command("cancel", request)
        validate_timeout(timeout)
        prepared = prepare_encoded_request(
            self._config, command[0], command[1], RequestOptions(timeout=timeout)
        )
        response = await self._transport.execute(prepared)
        return catch_decode(self._config, command[0], response, catch_parse_cancel)

    async def scrub_retention_generation(
        self,
        generation: int,
        request: RetentionScrubRequest | None = None,
        *,
        timeout: float | None = None,
    ) -> RetentionScrubResponse:
        """Fresh base check; network cancellation does not prove worker termination."""
        self._ensure_open()
        command = scrub_command(generation, RetentionScrubRequest() if request is None else request)
        prepared = prepare_scrub(self._config, command, timeout)
        response = await self._transport.execute(prepared)
        return decode_scrub(self._config, command, response, generation)

    async def plan_retention_reclamation(
        self, request: RetentionReclamationPlanRequest, *, timeout: float | None = None
    ) -> RetentionReclamationPlanResponse:
        self._ensure_open()
        command = plan_command(request)
        validate_timeout(timeout)
        prepared = prepare_encoded_request(
            self._config, command[0], command[1], RequestOptions(timeout=timeout)
        )
        response = await self._transport.execute(prepared)
        return decode_reclamation(
            self._config, command[0], response, lambda body: parse_plan(body, command[2])
        )

    async def reclaim_retention_generations(
        self,
        request: RetentionReclaimRequest,
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> RetentionTerminalHttpResponse:
        self._ensure_open()
        return await self._reclamation_terminal(
            terminal_command(request, reclaim=True), idempotency_key, timeout
        )

    async def discard_failed_retention_generations(
        self,
        request: RetentionDiscardFailedRequest,
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> RetentionTerminalHttpResponse:
        self._ensure_open()
        return await self._reclamation_terminal(
            terminal_command(request, reclaim=False), idempotency_key, timeout
        )

    async def _reclamation_terminal(
        self, command: TerminalCommand, key: str, timeout: float | None
    ) -> RetentionTerminalHttpResponse:
        prepared = prepare_write(self._config, (command[0], command[1]), key, timeout)
        response = await self._transport.execute(prepared)
        return decode_reclamation(
            self._config, command[0], response, lambda body: parse_terminal(body, command)
        )

    async def register_retention_generation(
        self,
        request: RetentionRegisterRequest,
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> RetentionWriteResponse:
        return await self._retention_write(
            register_command(request), "building", None, idempotency_key, timeout
        )

    async def build_retention_generation(
        self,
        generation: int,
        request: RetentionBuildRequest | None = None,
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> RetentionWriteResponse:
        request = RetentionBuildRequest() if request is None else request
        return await self._retention_write(
            build_command(generation, request), "ready", generation, idempotency_key, timeout
        )

    async def fail_retention_generation(
        self,
        generation: int,
        request: RetentionFailRequest,
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> RetentionWriteResponse:
        return await self._retention_write(
            fail_command(generation, request), "failed", generation, idempotency_key, timeout
        )

    async def activate_retention_generation(
        self,
        generation: int,
        request: RetentionSwitchRequest,
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> RetentionWriteResponse:
        return await self._retention_write(
            switch_command(generation, request, rollback=False),
            "active",
            generation,
            idempotency_key,
            timeout,
        )

    async def rollback_retention_generation(
        self,
        generation: int,
        request: RetentionSwitchRequest,
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> RetentionWriteResponse:
        return await self._retention_write(
            switch_command(generation, request, rollback=True),
            "active",
            generation,
            idempotency_key,
            timeout,
        )

    async def _retention_write(
        self,
        command: tuple[Endpoint, bytes],
        state: str,
        generation: int | None,
        key: str,
        timeout: float | None,
    ) -> RetentionWriteResponse:
        self._ensure_open()
        request = prepare_write(self._config, command, key, timeout)
        response = await self._transport.execute(request)
        return decode_write(self._config, command[0], response, state, generation)

    async def ingest(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> Any:
        return await self._json(
            INGEST,
            request,
            RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
        )

    async def build_index_generation(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> Any:
        return await self._json(
            BUILD_INDEX_GENERATION,
            request,
            RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
        )

    async def active_index_generation(self, index_id: str, *, timeout: float | None = None) -> Any:
        return await self._json(
            active_index_generation(index_id), None, RequestOptions(timeout=timeout)
        )

    async def index_generation(
        self, index_id: str, generation: int, *, timeout: float | None = None
    ) -> Any:
        return await self._json(
            index_generation(index_id, generation), None, RequestOptions(timeout=timeout)
        )

    async def activate_index_generation(
        self,
        index_id: str,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> Any:
        return await self._index_mutation(
            activate_index_generation(index_id), request, idempotency_key, timeout
        )

    async def rollback_index_generation(
        self,
        index_id: str,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> Any:
        return await self._index_mutation(
            rollback_index_generation(index_id), request, idempotency_key, timeout
        )

    async def reclaim_index_generations(
        self,
        index_id: str,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> Any:
        return await self._index_mutation(
            reclaim_index_generations(index_id), request, idempotency_key, timeout
        )

    async def _index_mutation(
        self,
        endpoint: Endpoint,
        request: Mapping[str, Any],
        idempotency_key: str,
        timeout: float | None,
    ) -> Any:
        return await self._json(
            endpoint,
            request,
            RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
        )

    async def query(self, request: Mapping[str, Any], *, timeout: float | None = None) -> Any:
        return await self._json(QUERY, request, RequestOptions(timeout=timeout))

    async def query_sql(self, request: Mapping[str, Any], *, timeout: float | None = None) -> Any:
        return await self._json(QUERY_SQL, request, RequestOptions(timeout=timeout))

    async def query_page(self, request: Mapping[str, Any], *, timeout: float | None = None) -> Any:
        return await self._json(QUERY_PAGE, request, RequestOptions(timeout=timeout))

    async def iter_query_rows(
        self,
        query: Mapping[str, Any],
        *,
        page_rows: int = 1000,
        execution: QueryPageExecution = "materialized",
        max_pages: int = 100,
        max_rows: int = 100_000,
        total_timeout: float | None = None,
    ) -> AsyncIterator[Any]:
        timeout = self._config.request_timeout if total_timeout is None else total_timeout
        validate_iterator_limits(
            page_rows=page_rows,
            max_pages=max_pages,
            max_rows=max_rows,
            total_timeout=timeout,
        )
        if timeout > self._config.request_timeout:
            raise InvalidRequestError("total_timeout cannot exceed the configured request timeout")
        deadline = time.monotonic() + timeout
        request: Mapping[str, Any] = {
            "query": dict(query),
            "page_rows": page_rows,
            "execution": execution,
        }
        seen: set[str] = set()
        emitted = 0
        for _ in range(max_pages):
            remaining = remaining_page_time(deadline)
            page = parse_query_page(
                await self.query_page(request, timeout=min(remaining, self._config.request_timeout))
            )
            remaining_page_time(deadline)
            if emitted + len(page.rows) > max_rows:
                raise InvalidRequestError("query page iterator exceeded max_rows")
            for row in page.rows:
                remaining_page_time(deadline)
                yield row
            emitted += len(page.rows)
            if page.complete:
                return
            assert page.continuation is not None
            if page.continuation in seen:
                raise ProtocolError("query page continuation repeated")
            seen.add(page.continuation)
            request = {"continuation": page.continuation}
        raise InvalidRequestError("query page iterator exceeded max_pages")

    async def graph_rag(
        self,
        *,
        query: str,
        query_vector: list[float] | tuple[float, ...] = (),
        max_hops: int = 2,
        max_candidates: int = 500,
        max_index_work: int = 1_000_000,
        max_evidence: int = 30,
        valid_time: int | None = None,
        snapshot_seq: int | None = None,
        mode: RetrievalMode = "strict",
        timeout: float | None = None,
    ) -> EvidenceBundle:
        request: JsonObject = {
            "query": query,
            "query_vector": list(query_vector),
            "max_hops": max_hops,
            "max_candidates": max_candidates,
            "max_index_work": max_index_work,
            "max_evidence": max_evidence,
            "mode": mode,
        }
        if valid_time is not None:
            request["valid_time"] = valid_time
        if snapshot_seq is not None:
            request["snapshot_seq"] = snapshot_seq
        return parse_evidence_bundle(
            await self._json(GRAPH_RAG, request, RequestOptions(timeout=timeout))
        )

    async def register_context(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> Any:
        return await self._json(
            REGISTER_CONTEXT,
            request,
            RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
        )

    async def upsert_semantic_document(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> Any:
        return await self._json(
            UPSERT_SEMANTIC_DOCUMENT,
            request,
            RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
        )

    async def upsert_memory(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> ManagedWriteResponse:
        return parse_managed_write_response(
            await self._json(
                UPSERT_MEMORY,
                request,
                RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
            )
        )

    async def list_memories(
        self, *, agent_id: str | None = None, timeout: float | None = None
    ) -> tuple[MemoryRecord, ...]:
        return parse_memory_list(
            await self._json(
                list_memories(agent_id=agent_id), None, RequestOptions(timeout=timeout)
            )
        )

    async def search_memories(
        self, request: Mapping[str, Any], *, timeout: float | None = None
    ) -> MemorySearchResponse:
        return parse_memory_search_response(
            await self._json(SEARCH_MEMORIES, request, RequestOptions(timeout=timeout))
        )

    async def reap_expired_memories(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> MemoryTtlReapResponse:
        return parse_memory_ttl_reap_response(
            await self._json(
                REAP_EXPIRED_MEMORIES,
                request,
                RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
            )
        )

    async def delete_memory(
        self,
        memory_id: str,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> ManagedWriteResponse:
        return parse_managed_write_response(
            await self._json(
                delete_memory(memory_id),
                request,
                RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
            )
        )

    async def record_memory_feedback(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> ManagedWriteResponse:
        return parse_managed_write_response(
            await self._json(
                RECORD_MEMORY_FEEDBACK,
                request,
                RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
            )
        )

    async def record_reviewed_memory_feedback(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> ManagedWriteResponse:
        return parse_managed_write_response(
            await self._json(
                RECORD_REVIEWED_MEMORY_FEEDBACK,
                request,
                RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
            )
        )

    async def search_memory_feedback(
        self, request: Mapping[str, Any], *, timeout: float | None = None
    ) -> MemoryFeedbackSearchResponse:
        return parse_memory_feedback_search_response(
            await self._json(SEARCH_MEMORY_FEEDBACK, request, RequestOptions(timeout=timeout))
        )

    async def get_memory_feedback(
        self, feedback_id: str, *, timeout: float | None = None
    ) -> MemoryFeedbackRecord:
        return parse_memory_feedback_record(
            await self._json(
                get_memory_feedback(feedback_id), None, RequestOptions(timeout=timeout)
            )
        )

    async def adjudicate_memory_feedback(
        self,
        feedback_id: str,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> ManagedWriteResponse:
        return parse_managed_write_response(
            await self._json(
                adjudicate_memory_feedback(feedback_id),
                request,
                RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
            )
        )

    async def get_memory_feedback_adjudication(
        self, feedback_id: str, *, timeout: float | None = None
    ) -> MemoryFeedbackAdjudicationState:
        return parse_memory_feedback_adjudication_state(
            await self._json(
                get_memory_feedback_adjudication(feedback_id),
                None,
                RequestOptions(timeout=timeout),
            )
        )

    async def search_memory_feedback_adjudications(
        self,
        feedback_id: str,
        request: Mapping[str, Any],
        *,
        timeout: float | None = None,
    ) -> MemoryFeedbackAdjudicationSearchResponse:
        return parse_memory_feedback_adjudication_search_response(
            await self._json(
                search_memory_feedback_adjudications(feedback_id),
                request,
                RequestOptions(timeout=timeout),
            )
        )

    async def consolidate_memory(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> ManagedWriteResponse:
        return parse_managed_write_response(
            await self._json(
                CONSOLIDATE_MEMORY,
                request,
                RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
            )
        )

    async def get_memory_consolidation(
        self, consolidation_id: str, *, timeout: float | None = None
    ) -> MemoryConsolidationRecord:
        return parse_memory_consolidation_record(
            await self._json(
                get_memory_consolidation(consolidation_id),
                None,
                RequestOptions(timeout=timeout),
            )
        )

    async def outbox(
        self,
        *,
        consumer: str | None = None,
        after_seq: int | None = None,
        limit: int | None = None,
        timeout: float | None = None,
    ) -> Any:
        return await self._json(
            outbox(consumer=consumer, after_seq=after_seq, limit=limit),
            None,
            RequestOptions(timeout=timeout),
        )

    async def ack_outbox(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: str,
        timeout: float | None = None,
    ) -> Any:
        return await self._json(
            ACK_OUTBOX,
            request,
            RequestOptions(idempotency_key=idempotency_key, timeout=timeout),
        )

    async def establish_deletion_hold(
        self,
        deletion_id: str,
        approval_bearer_token: str,
        request: Mapping[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any:
        return await self._json(
            establish_deletion_hold(deletion_id),
            request,
            RequestOptions(approval_bearer_token=approval_bearer_token, timeout=timeout),
        )

    async def get_deletion_record(
        self,
        deletion_id: str,
        *,
        timeout: float | None = None,
    ) -> Any:
        return await self._json(
            get_deletion_record(deletion_id),
            None,
            RequestOptions(timeout=timeout),
        )

    async def release_deletion_hold(
        self,
        deletion_id: str,
        approval_bearer_token: str,
        request: Mapping[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any:
        return await self._json(
            release_deletion_hold(deletion_id),
            request,
            RequestOptions(approval_bearer_token=approval_bearer_token, timeout=timeout),
        )

    async def semantic_export(
        self,
        document_id: str,
        *,
        format: Literal["compacted_json_ld", "n_quads"] = "compacted_json_ld",
        snapshot_seq: int | None = None,
        maximum_bytes: int = 4 * 1024 * 1024,
        deadline_ms: int = 1000,
        timeout: float | None = None,
    ) -> SemanticExport:
        endpoint = semantic_export(
            document_id,
            format=format,
            snapshot_seq=snapshot_seq,
            maximum_bytes=maximum_bytes,
            deadline_ms=deadline_ms,
        )
        result = await self.execute(endpoint, options=RequestOptions(timeout=timeout))
        if not isinstance(result, SemanticExport):
            raise InvalidRequestError("semantic export endpoint returned JSON unexpectedly")
        return result

    async def _json(
        self,
        endpoint: Endpoint,
        body: Mapping[str, Any] | None,
        options: RequestOptions,
    ) -> Any:
        result = await self.execute(endpoint, body=body, options=options)
        if not isinstance(result, ApiResponse):
            raise InvalidRequestError("JSON endpoint returned bytes unexpectedly")
        return result.value

    def _ensure_open(self) -> None:
        if self._closed:
            raise InvalidRequestError("client is closed")
