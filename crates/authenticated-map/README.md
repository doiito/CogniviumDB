# Authenticated immutable current-state map

This kernel verifies opaque values under a caller-supplied **trusted root**. It does not authenticate
users or establish which root is current. A native security adapter must obtain and fence the current
root independently of old business snapshots and restored backups. A user-supplied root is not a grant.

Keys are 256-bit identity digests. Compressed binary radix nodes use a versioned little-endian encoding
and domain-separated BLAKE3 hashes. A value is at most 16 KiB. Every proof/update has at most 257 nodes
and 35,627 encoded bytes, including a deliberately adversarial 256-level path. Equal key/value sets
produce equal roots independent of insertion order. There is no remove operation: a security domain
must retain revision-bearing denial/tombstone values when revoking metadata rather than reset history.

`AuthenticatedProof::load` validates each node hash before following pointers. The source must enforce
the supplied payload limit before materialization and call its borrowed visitor once. The limit also
respects the remaining logical node-read bytes. Unknown or unbounded providers fail closed. Imported
WAL proofs use `from_nodes` against the trusted predecessor root and cannot omit or append path nodes.
The caller's shared ResourceBudget and absolute deadline are retained across load/update work.

Proof and PreparedUpdate each reserve a conservative 128 KiB logical shape before source reads or owned
allocations. The reservation survives borrowed values. These are ownership charges, not allocator RSS.
Node-source allocations belong to that provider's budget. Old roots remain mathematically valid; only
the outer security lease decides whether they can authorize a present request.

```rust
use cognivium_authenticated_map::{AuthenticatedProof, empty_root};
use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use std::time::Duration;

let memory = SharedMemoryBudget::new(1024 * 1024);
let mut work = ResourceBudget::new(1024, 64 * 1024,
    Deadline::after(Duration::from_secs(1)));
let proof = AuthenticatedProof::from_nodes(empty_root(), [1; 32], &[], &memory, &mut work)?;
assert!(proof.value().is_none());
let update = proof.prepare_update(b"opaque revision-bearing metadata", &memory, &mut work)?;
assert_eq!(update.nodes().len(), 1);
assert_ne!(update.root(), empty_root());
# Ok::<(), cognivium_authenticated_map::MapError>(())
```

This example prepares a mathematical first node. Publication/root activation belongs to the existing
WAL transaction coordinator. The separate Storage adapter provides governed node reads and batches;
native trusted labels, combined security-state floors and mandatory data authorization are further
required integration work. Physical reclamation must preserve every live or retained root.
