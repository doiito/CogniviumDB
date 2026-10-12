# CogniviumDB Java SDK

## Finite catch-up sessions

Seven typed helpers cover prepare/status/advance, prepared activation/rollback, Active
refresh and cancellation. Immutable `RetentionCatchUpRequest` retains complete initial
limits with exact `BigInteger` generation; `toJson/fromJson` preserve the closed command.
Continuation requests contain only a redacted session; switches require explicit CAS
and key/options. Management session observations require `retention.manage`; ordinary
health reads independently require `retention.read`. No automatic retry, renewal, budget
refill or close-time cancellation. An uncertain switch needs explicit original ordinary
switch confirmation with unchanged initial limits, generation, CAS, key and scope; this
may complete an uncommitted operation. Sessions do not survive server restart.
See the [Go/Java guide](../../docs/RETENTION_GO_JAVA_CATCH_UP.md) and
[verification scope](../../docs/RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md).

The Java 8 source API has typed Retention administrative operations using the existing
single-exchange transport. A dedicated `system` credential with `retention.manage` is
required for writes; use a separate `retention.read` identity for status observations.

## Explicit activation and rollback

These fragments assume an existing client and explicitly chosen generation identities:

```java
RetentionWriteResponse active = client.activateRetentionGeneration(
    ready.generation(), new RetentionSwitchRequest(null), "activate-42");

RetentionSwitchRequest rollback = new RetentionSwitchRequest(observedActiveGeneration);
RetentionWriteResponse rolled = client.rollbackRetentionGeneration(
    retiredGeneration, rollback, "rollback-43");
```

`new RetentionSwitchRequest(null)` explicitly means first activation only. A null request,
zero CAS, self-CAS or null rollback CAS is invalid. Targets accept exact `BigInteger` or
canonical decimal strings; do not convert u64 values through signed `long` or floating point.
Each method accepts either an explicit key or the existing `RequestOptions.idempotent(key)`.

Request and `RetentionSwitchLimits` are immutable. Optional `withLimits(...)` and limit
`with...` methods return copies. Defaults include a 30-second server work deadline and
finite budgets; they do not extend the network timeout or server configuration. Configure
network bounds on the existing ClientConfig/RequestOptions, and close clients to release
idle resources and cancel in-flight exchanges. Custom transports must honor the original
absolute deadline, response cap and single-attempt SPI contract.

Persist each target, operation, complete request, original key and identity before sending.
Unknown outcomes do not trigger hidden retries or CAS refresh. Replay the same operation
to recover its original `active` receipt, even if the target is now retired or the server
restarted. Current-state reads are separate. Errors preserve original status/code/trace/
details/raw body; a missing build-progress observation is not fabricated as zero work.

## Fresh immutable-base verification

```java
RetentionScrubResponse proof = client.scrubRetentionGeneration("42");
RetentionScrubRequest bounded = RetentionScrubRequest.defaults().withLimits(
    RetentionInspectionLimits.defaults().withMaximumMetadataOperations(BigInteger.valueOf(10000)));
proof = client.scrubRetentionGeneration(BigInteger.valueOf(42), bounded,
    RequestOptions.defaults().withTimeoutMillis(5000));
```

Scrub requires `system` plus `retention.manage` despite being read-only. A missing/null
request selects finite defaults. Models are immutable and all twelve report u64 values
remain exact `BigInteger`. Both target types support generation-only, request, and
request/options overloads. Keys and approval tokens are forbidden. Each call performs a
fresh bounded check, with no proof cache or automatic retry. Network timeout only tightens
the configured transport; it does not rewrite the server-work deadline or prove cancellation
stopped server work. The complete proof covers immutable `base_artifact` only, not current
overlay or whole-database health. It does not repair, install, reclaim or clear fences.
Partial, malformed, over-budget and oversized reports fail closed; original API errors remain.

## Bounded planning and explicit terminal commands

```java
RetentionReclamationPlanResponse page = client.planRetentionReclamation(
    new RetentionReclamationPlanRequest(RetentionTerminalKind.RECLAIM_RETIRED));
RetentionReclaimRequest request = new RetentionReclaimRequest(chosenGenerations, page.revision());
String wire = request.toJson(); // Persist complete parameters, operation, key and identity first.
RetentionTerminalHttpResponse result = client.reclaimRetentionGenerations(request, originalKey);
RetentionDiscardFailedRequest failed = new RetentionDiscardFailedRequest(chosenFailed, revision);
result = client.discardFailedRetentionGenerations(failed, failedKey);
```

Plan requires an explicit policy and takes default/options overloads, without a key.
Both terminal methods take key/options overloads. Exact `BigInteger` generation sets are
bounded to 1..256 strictly ascending nonzero values and defensively copied. Models/lists
are immutable; `withLimits`/`withMinimumRetiredCommits` return new requests.
Use `RetentionReclaimRequest.fromJson(wire)` or `RetentionDiscardFailedRequest.fromJson(wire)`
to restore complete normalized requests, without inferring CAS or accepting missing fields.

Continuation is opaque String/null; planning is advisory, not a lease or health proof.
Fresh results require physical progress, replay returns null progress and the original
commit/trace. Pending is not deletion completion. No hidden retry, sorting, deduplication,
CAS refresh or key generation. After unknown outcomes, callers explicitly decide whether
to confirm the identical original request/key. See the [guide](../../docs/RETENTION_GO_JAVA_RECLAMATION.md)
and [verification](../../docs/RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md).

The repository SDK gate compiles with `--release 8 -Xlint:all -Werror` and executes
contracts and real transport tests. Class major version 52 alone is not Java 8 native
runtime acceptance. Full production, minimum-runtime and dual-native gates remain separate.

The default HTTP/1.1 pool reuses only fully framed 2xx responses. Any 3xx/4xx/5xx response
is returned with its original status and body, then its connection is retired because the
server may have rejected the request before consuming its body. The SDK never probes and
replays a failed write on another connection; recovery remains an explicit caller decision.
