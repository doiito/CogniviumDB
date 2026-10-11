# CogniviumDB Go SDK

Typed administrative methods use the same configured client and transport as the core
SDK. Retention mutations require a dedicated `system` credential with `retention.manage`;
ordinary catalog/health observations require `retention.read`, not merely management
permission. Catch-up session observations use `retention.manage`.

## Finite catch-up sessions

Seven typed helpers cover prepare/status/advance, prepared activation/rollback, Active
refresh and cancellation, each with `WithOptions`. Use `NewRetentionCatchUpRequest`
and `NewRetentionCatchUpSessionSwitchRequest`; the latter copies an explicit CAS, even
nil for first activation. All values remain exact `uint64`; snapshots do not permit
concurrent request mutation. Sessions are redacted from ordinary diagnostics, not durable
across server restart. No automatic retry, renewal, budget refill or close-time cancellation.
For an uncertain switch, explicitly confirm the original ordinary switch using its complete
initial limits, generation, CAS, key and scope; that can complete an uncommitted operation.
See the [Go/Java guide](../../docs/RETENTION_GO_JAVA_CATCH_UP.md) and
[verification scope](../../docs/RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md).

## Explicit activation and rollback

After registration and build have produced a Ready generation, choose CAS explicitly:

```go
first := cogniviumdb.NewRetentionSwitchRequest(nil) // Only first activation.
active, err := client.ActivateRetentionGeneration(ctx, ready.Generation, "activate-42", &first)
// Handle err and persist the operation identity and original receipt.

expected := observedActiveGeneration
rollback := cogniviumdb.NewRetentionSwitchRequest(&expected)
rolled, err := client.RollbackRetentionGeneration(ctx, retiredGeneration, "rollback-43", &rollback)
```

The target and expected active generation must be different nonzero `uint64` values;
only first activation permits a null CAS. `RetentionSwitchRequest{}` and a nil request
are invalid: use the constructor even for null. The constructor copies the supplied value;
`ExpectedActive()` returns a copy. `Limits` starts with finite server-aligned defaults and
can be adjusted before calling; never mutate a request concurrently with a call.

`ActivateRetentionGenerationWithOptions` and `RollbackRetentionGenerationWithOptions`
accept the existing `RequestOptions`. Its timeout can only tighten the configured network
timeout; the 30-second default work deadline does not enlarge it or server configuration.
The context controls cancellation. Calls make one attempt, with no automatic CAS refresh,
key generation or retry, including an uncertain timeout after commit.

Persist target, operation, original key, identity and complete request before sending.
`json.Marshal(request)` retains explicit CAS and all limits; `json.Unmarshal` requires the
closed complete shape, rejects duplicate/unknown fields and preserves the receiver on
failure. Restoring a request never infers CAS. Explicitly replay identical requests to
recover original `active` receipts after retirement or restart; read helpers report current
status. Response parsing retains exact u64, fixed byte caps and original `APIError` details.

## Fresh immutable-base verification

```go
proof, err := client.ScrubRetentionGeneration(ctx, generation, nil)
request := cogniviumdb.DefaultRetentionScrubRequest()
request.Limits.MaximumMetadataOperations = 10000
proof, err = client.ScrubRetentionGenerationWithOptions(ctx, generation, &request,
    cogniviumdb.RequestOptions{Timeout: 5 * time.Second})
```

Scrub requires a dedicated `system` identity with `retention.manage`, even though it is
read-only. A nil request selects finite defaults; an explicit zero-valued request is invalid.
All limits are scalar snapshots; never mutate requests concurrently. Full persisted requests
round-trip through exact closed JSON with atomic rejection. Keys and approval tokens are
not accepted. Each call makes one fresh bounded check, never a replay or cached proof.
The complete report covers only the immutable `base_artifact`, not the current overlay or
whole database. It never repairs, installs, reclaims or clears fences. Cancellation/timeout
does not prove server work stopped. u64 values are exact `uint64`; a small network timeout
does not rewrite the body work deadline. Original API errors are retained.

## Bounded planning and explicit terminal commands

```go
policy := cogniviumdb.DefaultRetentionReclamationPlanRequest(cogniviumdb.RetentionReclaimRetired)
page, err := client.PlanRetentionReclamation(ctx, &policy)
// Check err, choose explicit ascending generations and persist complete parameters/key.
request := cogniviumdb.NewRetentionReclaimRequest(chosenGenerations, page.Revision)
wire, err := json.Marshal(request)
outcome, err := client.ReclaimRetentionGenerations(ctx, originalKey, &request)
failed := cogniviumdb.NewRetentionDiscardFailedRequest(chosenFailed, observedRevision)
outcome, err = client.DiscardFailedRetentionGenerations(ctx, failedKey, &failed)
```

All three have `WithOptions`. Planning requires an explicit nonnil policy and has no key;
continuation is an opaque string pointer or nil. Terminal sets contain 1..256 nonzero,
strictly ascending exact `uint64` values. No sorting, deduplication, CAS refresh or retry.
Requests retain caller-owned mutable fields; methods snapshot bounded slices/scalars before
transport. Do not mutate during snapshot preparation. Persist complete JSON via Marshal,
and restore via Unmarshal; invalid complete requests leave the receiver unchanged.
Also preserve operation, original key and identity reference separately before sending.

Plan is advisory, not a lease. Fresh outcomes have physical progress; original-key replay
has nil progress and the original commit/trace. Pending is not deletion completion.
Unknown outcomes require an explicit caller decision using the identical original request
and key, never a new key. See the [guide](../../docs/RETENTION_GO_JAVA_RECLAMATION.md)
and [verification](../../docs/RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md).

Run `go test ./...`, `go vet ./...` and `go test -race ./...` from this directory for local
contracts. Actual daemon process tests require explicitly configured programs; skipped
live tests are not service acceptance or production certification.
