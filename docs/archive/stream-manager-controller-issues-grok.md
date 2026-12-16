# Code Review: Declarative StreamManager Controller (`5cb0b38..0abd543`)

- **Reviewed range:** `5cb0b38316c0ac7ec283c94478968d17f8ad71fd..0abd543cf276f4495a83961a5eb0e9a37dd46c1c` (`bc692f9`, `94a0bab`, `a27a3af`, `0abd543`)
- **Checked against:** `docs/plan/controller.md`, `docs/plan/create-stream.md`, `docs/plan/stream-manager-gate.md`
- **Line numbers:** refer to `HEAD` (`0abd543cf276f4495a83961a5eb0e9a37dd46c1c`)
- **Scope:** development phase. Breaking stored discriminants, Raft command tags, SQL migrations, wire responses, and config keys is acceptable. Prefer one concept, one name, and one owner for each behavior.

## Verdict

`IsolateNode` is the model the rest of this change should match: the handler persists desired state, wakes `controller_wake`, and returns. `NodeController`, `StreamController`, and `GcController` then share one leadership lease and one pass order. `StreamGate` keeps that pass from overlapping a seal on the same stream inside one process.

`CreateStream`, the `Epoch(0)` seal branch, drain watchers, and the client read path each still have a second implementation of a job the controller or `Describe*` response already owns. Fix those so a reader can answer "who places a stream?" and "when is a drain finished?" from one function.

| Severity | Open | Fixed |
|----------|------|-------|
| P1 (blocker) | 0 | 0 |
| P2 | 4 | 0 |
| P3 | 2 | 0 |

---

## P2 Issues (One Owner, One Outcome, One Watcher)

### P2-1 [P2] `[ ]` `CreateStream` runs a second reconciler beside `StreamController`

**Where:**
- `components/stream-manager/src/store/node_and_stream_handlers.rs:184-191` (rustdoc still says the response carries `primary_addr`)
- `components/stream-manager/src/store/node_and_stream_handlers.rs:295-321` (detached `ensure_epoch_primary_ready_locked`)
- `components/stream-manager/src/controller/mod.rs:84-87` (`controller_wake` lists `Connect`, `Disconnect`, `IsolateNode`, `UnisolateNode`; `CreateStream` is absent)
- `components/stream-manager/src/controller/stream_controller.rs:190-194` (`reconcile_sweep` already drives the same `Pending` row)
- `components/stream-manager/src/isolate.rs:451-454` (`IsolateNode` persists, wakes, returns)

**What is wrong:**
`handle_isolate_node` writes `Draining` plus `drain_mode` and returns. `handle_create_stream` writes the `Epoch(0)` spec and then spawns a task that acquires `StreamGate` and places the stream itself. `StreamController::reconcile_sweep` calls the same `drive_activation_locked` path. The spawn is a second reconciler:

- It does not observe `lease_lost`.
- It is not limited by `MAX_CONCURRENT_FAILOVERS`.
- Shutdown does not cancel it.
- `StreamGate` serializes only inside the process that spawned it.

After a leadership change the old task can still send `RegisterExtent` while the new leader's sweep or `DeleteStream` runs. Metadata CAS covers the epoch bump. It does not cover the ExtentNode. A delete can remove the row, and the old task's `RegisterExtent` can recreate the arena afterwards.

The handler comment still describes the old response (`primary_addr`). `CreateStreamResp` carries `request_id` and `stream_id`.

**Fix direction:**
- Delete the spawn. After `create_stream` commits, call `controller_wake().notify_one()` and return `CreateStreamResp`, matching `IsolateNode`.
- Keep placement in `drive_activation_locked`. The sweep is the only caller.
- Rewrite the handler comment to the declarative response.

**Test to add:** Create a stream with zero Alive nodes, assert the RPC returns at `Epoch(0)` `Pending`, then `Connect` an ExtentNode and run one `reconcile_once`. The stream reaches `Epoch(1)` `Ready` with no task spawned by the handler. A second case steps the leader down after commit and before the next pass: the old process must not call `RegisterExtent`.

---

### P2-2 [P2] `[ ]` `Epoch(0)` placement is reported as an already-advanced seal, and `AlreadyAllocated` does not persist `Superseded`

**Where:**
- `components/stream-manager/src/store.rs:57-60` (`already_advanced` means a concurrent seal already moved `stream.epoch`)
- `components/stream-manager/src/store/seal_advance.rs:84-108` (`confirm_already_advanced_epoch_locked` always sets `already_advanced: true` and `end_offset: 0`)
- `components/stream-manager/src/store/seal_advance.rs:152-162` (`Epoch(0)` with no extent returns that outcome)
- `components/stream-manager/src/store/epoch_reconciler.rs:179-180` (`AlreadyAllocated` becomes `DriveOutcome::Superseded` without writing `Superseded`)

**What is wrong:**
The first placement of `Epoch(1)` goes through `confirm_already_advanced_epoch_locked`. That helper's only callers that mean "someone else already advanced the epoch" are the stale-`expected_epoch` branches below it. The `Epoch(0)` branch is the initial placement. It still returns `already_advanced: true` and `end_offset: 0`. Every `PlannedSealOutcome::Sealed` match site ignores `already_advanced` (`..`), so the flag documents an event that did not happen and nothing checks it.

`allocate_initial_extent` returning `AlreadyAllocated` is mapped to `DriveOutcome::Superseded` and the sweep counts the row repaired. The `Epoch(0)` `Advance` row is left `Pending` unless the allocation transaction itself superseded it. The outcome name and the stored activation disagree, so the next sweep selects the same row again.

**Fix direction:**
- From the `Epoch(0)` branch, call `ensure_epoch_primary_ready_locked` and return `Sealed` for the epoch that call activated, with that epoch's primary.
- Keep `confirm_already_advanced_epoch_locked` for `expected_epoch < current_epoch`.
- Remove `already_advanced` if no caller reads it.
- On `AlreadyAllocated`, `supersede_activation` the `Epoch(0)` row before returning `DriveOutcome::Superseded`.

**Test to add:** Seal a stream that is still `Epoch(0)` with no extent. The outcome's epoch is `Epoch(1)`, `end_offset` is `0` because nothing was sealed, and the `Epoch(0)` row is `Superseded`. A second `allocate_initial_extent` on that stream returns `AlreadyAllocated` and leaves no `Pending` row at `Epoch(0)`.

---

### P2-3 [P2] `[ ]` Drain completion is three predicates, and one `DescribeNode` failure ends `ExtentNode::stop`

**Where:**
- `src/bin/lsctl.rs:729-730` (`is_node_fully_drained`: `Draining && active_primary_count == 0 && drain_safe`)
- `components/client/src/stream_client/admin.rs:389-411` (`wait_node_drained`, same predicate)
- `components/extent-node/src/lib.rs:550-553` (rustdoc still says the node loops `IsolateNode`)
- `components/extent-node/src/lib.rs:583-608` (`needs_drain`, and `describe_self` `None` breaks the loop)
- `components/extent-node/src/stream_manager_client.rs:533-554` (`describe_self` returns `None` on timeout, error frame, or empty list)

**What is wrong:**
`lsctl isolate --wait` and `StreamClient::wait_node_drained` finish only when the node is `Draining`, has no active primary, and `drain_safe` is true. `ExtentNode::stop` keeps waiting only while there is an active primary, or an active secondary with `drain_safe == false`. A `Draining` node with zero active replicas and `drain_safe == false` (sole-copy sealed S3, or a degraded active extent elsewhere) is finished for the process and unfinished for `lsctl`.

`describe_self` is called with a 2 second cap. Any `None` ends the watch. `DescribeNode` runs the global drain-safety aggregation, so a slow leader during a dense Panic drain looks the same as an unreachable StreamManager. `stop` then calls `reject_new_seal_prepares()` and drops the accept loop while `NodeController` may still be sending `SealExtentNodePrepare`.

The function rustdoc describes the removed loop. The inner comment describes the single `IsolateNode` plus watch.

**Fix direction:**
- Add `NodeDetail::is_drain_complete()` (`state == Draining && active_primary_count == 0 && drain_safe`) and use it from `lsctl`, `wait_node_drained`, and `ExtentNode::stop`.
- On `describe_self` returning `None`, sleep and retry until `shutdown_isolate_timeout`. Exit the watch early only when the SM session is closed.
- Replace the rustdoc step 1 with the single `IsolateNode(Panic)` plus the shared predicate.

**Test to add:** A Panic-isolated node whose `DescribeNode` times out once and then reports `active_primary_count > 0` must still be accepting `SealExtentNodePrepare`. The watch ends when `is_drain_complete` is true, including a node that has no secondaries but `drain_safe == false`.

---

### P2-4 [P2] `[ ]` A pending stream has three client policies for "not ready yet"

**Where:**
- `components/client/src/cluster/append.rs:57-59` (cache miss uses `refresh_route_wait_ready`)
- `components/client/src/cluster/read.rs:103-114` (`InvalidOffset` waits only when `try_refresh_route` returns `Ok(None)`)
- `components/client/src/cluster/admin.rs:156-160` (`query_primary_offset` treats `Ok(None)` and `Err` as "ask `query_offset`")
- `components/stream-manager/src/store/node_and_stream_handlers.rs:366-372` (no extents returns `Offset(0)` for a stream that exists)
- `components/broker-core/src/atg.rs:400-403` (comment still says the loser waits until `primary_ready`)

**What is wrong:**
`DescribeStream` already separates the two states: `Ok([])` is an existing stream with no ready extent, `UnknownStream` is a missing id. Append honors that by waiting. Read does not.

`Seek` on an `Epoch(0)` stream returns `InvalidOffset` because no ready extent contains the offset. `read_single_extent` then waits only for `try_refresh_route == Ok(None)`. If placement finishes during that seek, `try_refresh_route` returns `Ok(Some(route))`, caches it, and the function returns the original `InvalidOffset`. A transport error from the refresh takes the same arm and skips the existing retry loop.

`query_primary_offset` on the same empty describe falls through to `query_offset` and reports `0`. A pending stream and an empty ready stream produce the same high watermark. The ATG comment still describes the removed `primary_ready` poll.

**Fix direction:**
- On a cache miss, read calls `refresh_route_wait_ready` and then seeks once.
- `Ok(Some(_))` from a refresh after `InvalidOffset` seeks again. `UnknownStream` returns `UnknownStream`. A transport error uses the attempt retry.
- `query_primary_offset` waits the same way when the stream exists and has no ready extent, instead of reporting `Offset(0)`.
- Update the ATG comment to the current `CreateStream` plus append wait.

**Test to add:** Create a stream, finish placement before the client's `try_refresh_route`, and read offset 0. The read seeks the ready extent. A missing stream id returns `UnknownStream` from that read. `query_primary_offset` on a stream that is still `Epoch(0)` blocks until `Ready` or the request timeout, and does not return `0` while the describe is empty.

---

## P3 Issues (Visible `Pending` State, Current Names)

### P3-1 [P3] `[ ]` A `Pending` row the controller retries every pass never counts as stuck, and a failed list looks like an idle pass

**Where:**
- `components/stream-manager/src/store/epoch_reconciler.rs:147-165` (`placement_failed` calls `record_activation_failure`, which bumps `updated_at`)
- `components/stream-manager/src/store/epoch_reconciler.rs:548-564` (stuck gauge ignores rows with `updated_age_secs < 300`; the sweep page is `ORDER BY updated_at ASC`)
- `components/stream-manager/src/metadata/mysql/epoch_transition.rs:483-498` (`list_non_terminal_transitions` order)
- `components/stream-manager/src/controller/node_controller.rs:79-84` (`get_draining_nodes` error returns `Ok(0)`)
- `components/stream-manager/src/store/epoch_reconciler.rs:549-554` (sweep list error returns `0`)
- `components/stream-manager/src/controller/stream_controller.rs:348-350` (`get_streams_without_mutable_extent` error is logged and skipped)

**What is wrong:**
Declarative create leaves a stream `Pending` until a quorum of Alive nodes exists. Every failed placement rewrites `updated_at`, the sweep orders by that column, and the stuck gauge only counts rows in the current page older than 300 seconds. A stream that cannot be placed stays near the controller interval in age, so `epoch_transition_stuck_pending` stays 0. That is the steady state operators need to see.

The same pass turns a failed metadata list into success. `get_draining_nodes` returning an error skips evacuation and S3 offload and `reconcile_once` still returns `Ok`. The sweep and the sealed-only query do the same with a warning. Other queries in the pass use `?` and surface `controller reconciliation error`.

**Fix direction:**
- Age `epoch_transition_stuck_pending` from `created_at` or `register_attempts`, not from `updated_at`.
- Return list failures from `reconcile_drains`, `reconcile_sweep`, and `reconcile_capacity` as `Err` so the existing error log on `reconcile_once_fenced` is the single signal.

**Test to add:** Record `placement_failed` twice on one `Epoch(0)` row. After the second write, `updated_age_secs` is small and the stuck gauge still counts the row when `register_attempts` or `created_at` crosses the threshold. A `get_draining_nodes` error fails `reconcile_once`.

---

### P3-2 [P3] `[ ]` Comments and the controller interval still describe `heartbeat_checker`

**Where:**
- `components/stream-manager/src/store/seal_advance.rs:16-20` and `:62-63` (failover is documented as `heartbeat_checker`)
- `components/stream-manager/src/store/seal_advance.rs:29` (drive is still "claim → register → Ready")
- `components/common/src/config.rs:667-674` (`heartbeat_check_interval_ms` is "how often the heartbeat checker polls"; leadership comment says the lease holder runs the heartbeat checker)
- `components/stream-manager/src/lib.rs:279` (that field is passed to `run_controller` as `controller_interval`)
- `docs/plan/controller.md:83` (the plan kept the old key so existing TOML would not change)
- Test comments that still assert behavior of `heartbeat_checker`, including `tests/node_isolation/graceful_drain_and_unisolate.rs:234`, `:491`, `:507` and `tests/node_isolation/panic_isolation_and_lsctl.rs:345`, `:550`, `:623`

**What is wrong:**
The module that owns the loop is `controller`. The config field, its rustdoc, `seal_and_advance_epoch`'s rustdoc, and several isolation tests still name the deleted `heartbeat_checker`. `seal_advance` also documents a claim step that `ActivationState` no longer has. `docs/plan/controller.md` keeps `heartbeat_check_interval_ms` only to avoid a config break. This tree can rename the key.

**Fix direction:**
- Rename `heartbeat_check_interval_ms` to `controller_interval_ms` in `StreamManagerConfig`, `conf/stream-manager.toml`, and the tests and docs that set it.
- Point `seal_and_advance_epoch` and `seal_and_advance_epoch_planned` at `StreamController` and `NodeController`.
- Describe activation as `Pending` → `Ready` / `Superseded`.
- Replace `heartbeat_checker` in the isolation-test comments with `NodeController` or `StreamController`.

**Test to add:** None beyond compiling the renamed config field. The existing controller and isolation tests cover the loop.
