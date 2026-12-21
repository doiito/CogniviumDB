# Storage adapter for authenticated nodes

`SnapshotNodeSource` uses a host-pinned Storage API snapshot and observed head. Node rows have a
content-addressed system ID, fixed type/schema and a commit no newer than that head. The adapter uses
`get_row_with_payload_limit`, forwarding the same deadline and optional physical-read observer. It
never falls back to ordinary get_row or scans. The kernel authenticates payload hashes and paths before
decoding/following links. Root selection, freshness and user authentication remain the native host's job.

`PreparedNodeBatch` holds a 256 KiB shared-parent reservation through the source batch's lifetime. Its
borrowed MutationBatch can be passed to Storage.prepare; the resulting publication capability owns its
own provider allocations. A native combined batch must keep the source owner alive and separately
account for any additional copies. The adapter does not publish, mint a durable receipt, write a sidecar
or select the next commit. New nodes/current root/labels/audit/Outbox must ultimately share the Engine's
existing WAL/storage transaction. The current adapter alone does not deliver native label management.

Production dependencies are limited to the authenticated kernel, common, Storage API and types.
Concrete LocalStorage appears only in dev dependencies and actual disk tests. Those tests exercise
Delta/Run/Base, old snapshots, close/reopen, prepare cancellation, same-batch root markers, CRC-valid
corruption, identity/schema fences and rejection before payload materialization. They are storage
contracts and do not substitute for the forthcoming Engine WAL/fault/backup/security-floor acceptance.
