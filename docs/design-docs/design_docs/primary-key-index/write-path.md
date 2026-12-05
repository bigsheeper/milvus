# Primary Key Index Write Path

## Background

When a collection maintains a primary key index on its streaming vchannels, an autocommit row write (`Insert V2` or `Upsert V2`) that overwrites an existing primary key must also delete the previous row at the same visibility timestamp across all partitions of the collection.

Historically, expressing an atomic delete+insert required wrapping writes in a WAL transaction (`BeginTxn` / `Delete` / `Insert` / `CommitTxn`). With the unified `Insert V2` and `Upsert V2` WAL format, `Upsert V2` already carries both inserted rows (field 1) and explicit `UpsertDeleteEffect` entries (field 2) under one `MessageID` and one `TimeTick`. Both formats share the exact same field-1 `InsertRows` wire prefix.

This document specifies how the primary key index integrates directly into the streaming node write path using `Insert V2` / `Upsert V2` without WAL transactions.

## Scope and Admission Rules

The write path is gated behind `streaming.pkindex.enabled` (default `false`) and applies per vchannel for collections whose primary key has `AutoID == false` (supporting `Int64` and `VarChar` primary keys). Collections with `AutoID == true` do not maintain a primary key index.

On a vchannel with an active primary key index target:

- **Autocommit `Insert V2` and `Upsert V2`**: Admitted through the primary key index write path.
- **Intra-batch duplicate primary keys**: Rejected with `InvalidArgument` (unrecoverable) before entering the in-flight queue.
- **Transactional `Insert` / `Upsert` (`TxnContext != nil`)**: Rejected with `UnrecoverableError`. The WAL transaction pipeline itself remains intact for other message types (such as oversized split deletes and legacy replay).
- **Legacy `Insert V1` (`Version != VersionV2`)**: Rejected with `UnrecoverableError`.
- **Autocommit `Delete`**: Bypasses write-path decision and appends directly. A concurrent insert before the delete is observed may receive a harmless redundant delete effect; once recovery observe applies an `AllPartitions` delete, the key is removed from the engine.
- **Replicated messages (`ReplicateHeader != nil`) and control-channel messages**: Bypass write-path decision.

## Architecture and Interceptor Placement

The streaming node WAL interceptor chain order is unchanged:

```text
idempotency -> redo -> lock -> replicate -> timetick -> shard -> partialupdate -> wal
```

The primary key index integrates at three existing boundaries without adding a new interceptor:

1. **`lock` interceptor (`PKIndexHook`)**:
   - `InterceptorBuildParam.PKIndexHook` (`interceptors.WriteHook`) is installed by the `shard` builder when `streaming.pkindex.enabled` is true.
   - Inside `lock.DoAppend`, after acquiring the shared vchannel lock and capturing the attempt record budget, and **before** `RowLock` (`partialupdate`) and `TimeTick`:
     - Calls `PKIndexHook.Acquire(ctx, msg)` and registers `defer func() { release(err) }()`.
     - Because `PKIndexHook` runs before `RowLock`, same-PK writers are serialized FIFO before timestamp allocation, and a `WaitRequiredError` returns before `RowLock` is touched (preventing cross-lock cycles with `partialupdate`).
     - Release runs in LIFO order (`RowLock` first, then `PKIndexHook`, then vchannel unlock), so `PKIndexHook`'s release callback observes the final append error and assigned `TimeTick`.

2. **`redo` interceptor (`WaitRequiredError`)**:
   - When the primary key index is not yet ready (initial table installation) or must wait for recovery observe to catch up to a barrier `TimeTick`, `Decide` returns `*dedup.WaitError` without registering any keys in the in-flight set.
   - `PKIndexHook.Acquire` translates it into `*interceptors.WaitRequiredError`.
   - `lock` releases the vchannel and global locks on return; `redo` catches `*interceptors.WaitRequiredError`, suspends any outer admission lock via `interceptors.WaitOutsideAppend`, waits (respecting caller cancellation and `GracefulClose`), and retries the append loop.

3. **`shard` interceptor (in-place promotion and delete-effect merge)**:
   - `shard` owns the vchannel target registry (populated at WAL open from `ShardManager` schemas, updated on `CreateCollection`, `RestoreSnapshot`, and `DropCollection`, and closed on `Close`).
   - In `handleInsertOrUpsert`, after schema validation, optional function materialization, and row sizing, and **before** `deleteBytes` accounting, `AssignSegments`, and `CheckProperties`:
     - **`Insert V2` with companion delete PKs**: Calls `message.PromoteInsertToUpsertWithDeleteEffects` to promote the message in place to `Upsert V2` with one `AllPartitions` delete effect. Field-1 `InsertRows` bytes are copied unchanged without decoding ordinary column values; `fastpb.CompactDeleteEffects` compacts full-batch deletes to `AllInsertedKeys`; encryption (if enabled) re-encrypts the payload and updates `_ch`.
     - **`Upsert V2` with companion delete PKs**: Computes the subset of companion PKs not already covered by an existing `AllPartitions` delete effect. Partition-scoped delete effects do not cover other partitions and are preserved untouched. If uncovered keys exist, calls `message.ReplaceUpsertDeleteEffectsWithUndo` to append one `AllPartitions` delete effect while copying field-1 `InsertRows` and field-3 `PartialUpdateCas` unchanged. If all companion PKs are already covered, no rewrite occurs.
     - **`Insert V2` with zero companion delete PKs**: No rewrite; the message remains `Insert V2`.
   - Because `timetick` converts the same `*messageImpl` pointer via `msg.IntoImmutableMessage(msgID)` for `Acker.Ack` -> `WriteAheadBuffer` -> `QueryMVCCManager.Publish`, in-place promotion ensures downstream WAL consumers, WAB readers, and `QueryMVCCManager` (`TransformingTimetick`) automatically observe `Upsert V2`.
   - If `AssignSegments`, `CheckProperties` (property budget check), or the downstream append fails or triggers `ErrRedo`, a `defer` in `handleInsertOrUpsert` restores `_t`, `_h`, `_ch`, `payload`, and invalidates the projection cache (leaving `_tt` intact for `InDoubt` classification), so `redo` always retries on the clean original message.

## In-Flight State Machine and Concurrency (`internal/pkindex/dedup`)

The `dedup` package decides for each autocommit write which keys already exist. It reads the vchannel's persistent/test `engine.RW` and never writes to it; the WAL recovery observe path is the sole writer to the engine.

### Visibility Invariant (Rules A & B)

Between WAL append acknowledgment and recovery observe applying the record to the engine, a key is visible in an in-memory per-vchannel in-flight set:

- **Rule A (Observe)**: Observe writes the record to the engine **first**, then calls `Decider.Observe(tt, pks)` to remove entries committed at `<= tt` from the in-flight set.
- **Rule B (Decide)**: `Decide` checks the in-flight set **first**, then probes the engine (`MultiGet`) for keys that missed the in-flight set.

Together, Rules A and B guarantee that no committed key can fall through the gap between the in-flight set and the engine.

### Per-Key FIFO Serialization

To prevent two concurrent writers of the same primary key from both missing each other and omitting a companion delete, `inflightSet` maintains a per-key FIFO queue:

1. `enqueue(pks)` appends a new `inflightWrite` entry to each key's queue under a short mutex and collects the immediately preceding unsettled entries (`ahead`).
2. `waitAhead(ctx, w, ahead)` blocks outside the mutex until every predecessor entry settles (either `Appended`, `NotAppended`, or `InDoubt`). If `ctx` is canceled while waiting, the entry marks itself canceled and removes itself only after its own predecessors settle, preserving transitive ordering for waiters behind it.
3. Once all predecessors settle, `Decide` checks the in-flight set (seeing any committed or in-doubt predecessor) and probes the engine for remaining keys.
4. Because `Decide` runs before `TimeTick` allocation, a later writer on the same key is guaranteed to start timestamp allocation only after the earlier writer's append has completed and obtained an earlier `TimeTick`.

### Intent Resolution (`Appended` / `NotAppended` / `InDoubt`)

Every `WriteIntent` returned by `Decide` must be resolved exactly once by `lock`'s deferred release callback:

- **`Appended(tt)`** (`appendErr == nil`): Marks the entry committed with its WAL `TimeTick` and unblocks waiters. The keys remain visible in the in-flight set until `Observe(tt, pks)` removes them.
- **`NotAppended()`** (error occurred before the message could reach the WAL: `rejectedBeforeAppend` in `shard`, `ErrRedo`, `PreparationRequiredError`, or `TimeTick` unchanged/unset): Removes the entry immediately and unblocks waiters.
- **`InDoubt(tt)`** (error occurred after dispatch to the WAL with assigned `tt`): Unblocks waiters immediately and keeps the keys visible as "may exist" until `Observe` advances past `tt` (at which point either the write was observed into the engine or its `TimeTick` passed without landing).

## Engine Abstraction, Configuration, and Observability

- **Engine factory**: `shard.RegisterEngineFactory` decouples the write path from the storage engine implementation. Production binaries without a registered engine panic at startup if `streaming.pkindex.enabled` is set to `true`. Test builds register an in-memory `Engine` under `//go:build test`.
- **Configuration**: `streaming.pkindex.enabled` (`refreshable:"false"`, default `false`).
- **Metrics**:
  - `milvus_streamingnode_pkindex_probed_keys_total{node_id, result="hit"|"miss"}`
  - `milvus_streamingnode_pkindex_companion_delete_keys_total{node_id}` (incremented only on durable append)
  - `milvus_streamingnode_pkindex_decide_duration_seconds{node_id}`
  - `milvus_streamingnode_pkindex_lock_wait_duration_seconds{node_id}`
