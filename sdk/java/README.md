# CogniviumDB Java SDK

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

The repository SDK gate compiles with `--release 8 -Xlint:all -Werror` and executes
contracts and real transport tests. Class major version 52 alone is not Java 8 native
runtime acceptance. Full production, minimum-runtime and dual-native gates remain separate.
