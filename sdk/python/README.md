# CogniviumDB Python SDK

Python 3.10+ synchronous and asynchronous clients for CogniviumDB HTTP/JSON protocol v1.

```python
from cogniviumdb import Client, ClientConfig

config = ClientConfig(
    base_url="https://db.example",
    bearer_token="read-from-a-secret-source",
)
with Client(config) as client:
    bundle = client.graph_rag(query="disk pressure", max_candidates=50)
    print(bundle.trace.sparse_candidates, bundle.trace.sparse_index_generation)
```

For local development only, set `allow_insecure_loopback=True`. Mutating methods require an
explicit idempotency key. Clients do not retry or follow redirects. Use `AsyncClient` in an async
application; never share a client across a process fork.
GraphRAG responses are validated typed models; `EvidenceBundle.raw` preserves unknown response
fields for forward compatibility.

All eleven Memory helpers also return validated typed models (sync and async):
write/delete/feedback/consolidate return `ManagedWriteResponse`; list returns a tuple of
`MemoryRecord`; search, TTL reaping, feedback reads and consolidation proof reads return
their named response models. For example:

```python
with Client(config) as client:
    result = client.search_memories({"agent_id": "agent-1"})
    for memory in result.records:
        print(memory.id, memory.version, memory.kind)
        if memory.derivation is not None:
            print(memory.derivation.consolidation_id)
```

Use attributes rather than dictionary indexing for these responses. Each model's `raw`
preserves the original wire fields; low-level `execute` still returns raw JSON. Malformed
declared fields raise `ProtocolError`. Digest fields describe server-provided proof metadata;
parsing them is not independent cryptographic verification. Other untyped endpoints remain
available through their existing methods. Request bodies remain mappings.

`max_candidates` limits returned candidates. The independent `max_index_work` keyword
(also on `AsyncClient`) defaults to 1,000,000 and accepts 1 through 100,000,000.
It is shared by sparse, fulltext, vector and graph index searches; it does not budget model
inference or authority fallback. Existing server-side stage I/O and deadline limits still apply.

## Retention administrative reads

### Bounded catch-up sessions

Both synchronous and asynchronous clients expose `catch_up_retention_generation`,
`retention_catch_up_status`, `advance_retention_catch_up_session`,
`activate_retention_catch_up_session`, `rollback_retention_catch_up_session`,
`refresh_retention_catch_up_session` and `cancel_retention_catch_up_session`.
Use a dedicated system credential with `retention.manage`.

```python
from cogniviumdb import RetentionCatchUpRequest, RetentionCatchUpSessionRequest

prepared = client.catch_up_retention_generation(RetentionCatchUpRequest(1))
locator = RetentionCatchUpSessionRequest(prepared.session)
advanced = client.advance_retention_catch_up_session(locator)
released = client.cancel_retention_catch_up_session(locator)
```

Generation 1 must already be Ready/Active/Retired. Models are frozen and integers exact;
session fields are hidden from model repr. The default server session has one original
30-second absolute deadline and cumulative budget: no refill, renewal, retry or automatic
cancel on client close. AsyncClient has the same methods, each awaited. Only the two
durable switches require `idempotency_key` and an explicit `expected_active` in
`RetentionCatchUpSessionSwitchRequest` (None is valid only for activate).
Do not log session or treat it as a credential or durable lease. Unknown/consumed/expired/
server-restarted locators return 404. Before dispatching a switch save its original
generation, complete initial limits, CAS, key and scope semantics. If the result is unknown,
explicitly confirm through the ordinary activate/rollback method using those original
parameters; it can complete a not-yet-committed operation. Do not replace the key or retry
the consumed session. Cancellation does not undo an already-dispatched commit.

### Catalog and health

Use a dedicated credential with `retention.read` and `system` scope. Both `Client` and
`AsyncClient` provide typed `retention_generations`, `retention_generation` and
`retention_health`. All u64 fields are exact Python integers; results are frozen models.

```python
from cogniviumdb import RetentionGenerationsRequest

with Client(config) as client:
    first = client.retention_generations(RetentionGenerationsRequest(limit=32))
    if first.continuation is not None:
        second = client.retention_generations(
            RetentionGenerationsRequest(limit=32, continuation=first.continuation)
        )
    print(client.retention_health().catalog_revision)
```

Keep the continuation string opaque and preserve the same state filter. An empty page
with a continuation is not finished. Paging and retries are explicit; set total limits
in the application if continuing beyond this example. A stale cursor raises a non-retryable
`ServerError` with code `RETENTION_CATALOG_CURSOR`; restarting a scan is an application choice.
The optional `timeout` only tightens the configured network timeout; `deadline_ms` in
the request independently bounds server work. List responses are bounded by the requested
output limit and client configuration; single-generation/health reads are additionally
bounded to 2048 bytes before parsing, including custom transports. Invalid declared DTOs
raise `ProtocolError`. These reads are not lifecycle writes or cryptographic verification.

## Fresh Retention base inspection

`Client` and `AsyncClient` provide `scrub_retention_generation(generation, request=None,
timeout=None)` with a dedicated **system** `retention.manage` credential. This is a fresh
read-only physical check on every invocation, not an idempotent write or a cached proof:

```python
from cogniviumdb import RetentionInspectionLimits, RetentionScrubRequest

proof = client.scrub_retention_generation(
    1, RetentionScrubRequest(RetentionInspectionLimits(deadline_ms=30000)), timeout=5
)
assert proof.full_artifact and proof.scope == "base_artifact"
# AsyncClient: proof = await client.scrub_retention_generation(1)
```

All u64 fields are exact integers and DTOs are frozen. No idempotency key, approval,
tenant, path, automatic retry or repair is accepted. The default business deadline is
30 seconds; network timeout can only tighten configured timeout and does not rewrite
that deadline or prove background work stopped. A complete report covers the immutable
base only, not the current overlay/whole database. The 2048-byte success and 4096-byte
transport/error limits also obey smaller client caps; partial/forged/over-budget proofs
are rejected. Original `ServerError` diagnostics remain available explicitly.

## Retention reclamation planning and explicit terminal commands

Both clients expose `plan_retention_reclamation`, `reclaim_retention_generations` and
`discard_failed_retention_generations` using dedicated system `retention.manage` credentials.
Planning is advisory, not a lease, base-health proof or automatic deletion selection.

```python
from cogniviumdb import (
    RetentionReclamationPlanRequest, RetentionReclaimRequest,
    encode_retention_reclaim_request, decode_retention_reclaim_request,
)

page = client.plan_retention_reclamation(RetentionReclamationPlanRequest("reclaim_retired"))
# Targets must be explicitly chosen by the application, not inferred from Eligible rows.
saved_request = encode_retention_reclaim_request(RetentionReclaimRequest((1, 3), page.revision))
key = "application-reclaim-001"
# Reliably save saved_request, key and trusted identity before sending (no credential logging).
outcome = client.reclaim_retention_generations(
    decode_retention_reclaim_request(saved_request), idempotency_key=key,
)
```

AsyncClient uses the same types with `await`. Failed-generation discard uses
`RetentionDiscardFailedRequest` and the corresponding
`encode_retention_discard_failed_request` / `decode_retention_discard_failed_request`.
The helpers persist complete CAS/grace/default budgets, not credentials or atomic files.
Generations must be an immutable tuple of 1..256 nonzero strictly ascending exact integers;
requests/results are frozen. Explicit plan operation is required; opaque continuation is
returned unchanged on the next request with the same policy. No automatic paging, sorting,
deduplication, retry, CAS refresh or compensation occurs.

Fresh `physical_progress` observes this attempt; replay returns the original receipt and
`None` progress. Pending does not prove physical deletion completed. Timeout may follow a
commit: explicitly confirm the complete original request and key, never guess new CAS/key.
Concurrent commands can return `RETENTION_WRITE_BUSY`. Network timeout only tightens config,
never rewrites business deadline. Plan response cap is min(client cap, requested output cap),
terminal cap min(client cap,8192), before JSON decoding including errors/custom transports.
See the [full guide](../../docs/RETENTION_LANGUAGE_RECLAMATION.md) and
[scoped verification](../../docs/RETENTION_LANGUAGE_RECLAMATION_VERIFICATION.md).

## Explicit Retention management

Management requires a separate credential with `retention.manage` and `system` scope.
Both clients expose register, build, fail, activate and rollback operations; none activates or deletes a
generation automatically. The asynchronous client uses the same request types with `await`.

```python
from cogniviumdb import RetentionRegisterRequest, ServerError

with Client(config) as client:
    registered = client.register_retention_generation(
        RetentionRegisterRequest("retention.paged", '{"version":1}'),
        idempotency_key="register-job-42",
    )
    try:
        ready = client.build_retention_generation(
            registered.generation, idempotency_key="build-job-42",
        )
    except ServerError as error:
        progress = error.retention_build_progress()  # absent -> None
        raise
```

Keep provider options as an original JSON object string, not an encoded JSON string value.
`RetentionBuildRequest` independently controls server deadline and resource budgets;
omitting it uses finite server-aligned defaults. `RetentionFailRequest("BUILD_ABORTED")`
is an explicit administrative decision, not a response to an uncertain timeout.
Counters and receipts use exact integers. Progress is a bounded, validated observation,
not a commit receipt; malformed progress raises `ProtocolError` without changing the
original `ServerError`.

Persist each operation's key, full request and identity before sending. A network timeout
may happen after commit: explicitly replay the same operation and key, not a new key.
Replays return the original operation receipt even if the current generation state changed.
The default one-hour build work deadline does not extend the configured network timeout;
`timeout` can only tighten it. Clients do not retry, poll or infer success from progress.

Activation and rollback require an explicit compare-and-swap observation. Do not automatically
refresh it after a conflict. `None` means first activation only; rollback needs a nonzero
expected active generation different from the target.

```python
from cogniviumdb import RetentionSwitchRequest, RetentionSwitchLimits

active = client.activate_retention_generation(
    ready.generation, RetentionSwitchRequest(expected_active=None),
    idempotency_key="activate-job-42",
)
# Later, after explicitly choosing another active generation:
rolled = client.rollback_retention_generation(
    previous_generation, RetentionSwitchRequest(expected_active=current_generation),
    idempotency_key="rollback-job-43",
)
```

The same methods are available with `await` on `AsyncClient`. Optional immutable
`RetentionSwitchLimits` defaults to a 30-second server work deadline and finite budgets;
it does not enlarge the network timeout or server configuration. Keep the original target,
CAS, limits and key for explicit replay. An `active` receipt is the original operation's
result, not a current status observation, including after retirement or server restart.
