# Independent current-policy floor

The trusted host maintains a private manifest outside the database directory and its backup lifecycle.
The database never writes it. A restored database must match the independent current policy generation
and canonical digest before an active lease is issued. This provider trusts the deployment operator;
it does not defend against that operator rolling back both the control plane and the database.

Schema 1 contains `authority`, nonzero `catalog_generation` and `floors` entries with `tenant`, nonzero
`policy_generation` and a 64-character lowercase nonzero `policy_digest`. The digest is the compiled
policy's canonical digest, not a hash of its raw JSON text. Unknown/duplicate keys, duplicate tenants,
noncanonical identities, over 4096 entries and sources exceeding 1 MiB are rejected.

`PrivateFilePolicyFloors::open` requires an existing absolute database root and a private absolute
source (0400/0600, regular file, no final symlink). The explicitly configured authority must match.
The host calls `refresh` separately; `current_floor` and `verify_current` perform no file/network I/O
and never queue behind a writer. Refresh at an interval shorter than the configured freshness, which
must be nonzero and at most 30 seconds. A missed refresh expires the source and fails closed. A bad
refresh invalidates earlier receipts, retaining the last good succession high water mark. Recovering
identical content does not revive those receipts. Each receipt also keeps its original expiry.

A new catalog must keep all existing tenants, never lower their policy generation, and retain their
digest when the policy generation is unchanged. An identical catalog may refresh availability;
same-revision content changes are rejected. A new process obtains the current independent source
again; its security depends on keeping this source out of the database restore operation.

The source refresh reserves a conservative 32 MiB transient shape and 6 MiB retained catalog under
an injected shared memory parent, plus a 64 KiB instance charge. Both catalogs remain charged during
an update. These are ownership accounting limits, not allocator RSS measurements. A real signed
control-plane/KMS provider can implement the same object-safe SPI later.

CogniviumDB exposes a host-only factory sharing its ResourceGovernor parent and an explicit active
management lease. No daemon refresh loop, mandatory data-API enforcement or trusted object labels
are delivered by this crate alone. Those remain separate required integration work.

Schema 2 additionally requires nonzero `security_generation` and a canonical nonzero `security_digest`
for every tenant. These bind the full security history, separately from the policy document. After a
schema-2 floor has been remembered, a later catalog cannot downgrade that tenant to schema 1. Policy
advancement must also advance security generation; security may advance with unchanged policy for
label changes. Same security generation cannot change its digest, and an increased generation cannot
reuse the old security digest. Schema-1 canonical digest/byte/depth/node contracts remain unchanged.

Version preflight does not construct a Value tree; escaped member names may use bounded Serde scratch
covered by the existing transient reservation. Each version then uses strict JSON with its own node cap.
Native `current_active_object_security` is a distinct lease requiring schema 2 and exact policy/security
matches. Policy-only management remains a repair path. Native label WAL operations and mandatory data
entrance enforcement are still required; this provider does not itself implement them.
