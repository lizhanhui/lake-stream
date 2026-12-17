# Review issues: parallel reconcile_sweep (DeepSeek)

Reviewed commit: `865c355` — `perf(stream-manager): parallelize reconcile_sweep with wave-balanced Epoch(0) placement`

## PRS-DS-001 — Overlapping sweeps fan out to ~64 concurrent transitions and race on Phase 2 rows

**Severity:** Medium

**Locations:**
- `components/stream-manager/src/store/epoch_reconciler.rs:696-703` (`future::join_all` over all deduped rows)
- `components/stream-manager/src/store/epoch_reconciler.rs:719-734` (terminal-activation Phase 2 rows bypass `StreamGate`)
- `components/stream-manager/src/controller/stream_controller.rs:130` (`spawn_transition_loop` calls `reconcile_sweep(32)`)
- `components/stream-manager/src/controller/stream_controller.rs:165` (`reconcile_failures_and_transitions` calls `reconcile_sweep(32)`)
- `components/stream-manager/src/controller/mod.rs:279` (main controller pass invokes `reconcile_failures_and_transitions` every `check_interval`)

**Problem:**
`reconcile_sweep()` is invoked concurrently by the dedicated transition loop and by the main controller reconciliation pass. Previously each sweep processed rows sequentially, so at most two transitions could be in flight. After this commit each sweep fans out up to `TRANSITION_SWEEP_BATCH_SIZE = 32` with `join_all`, so two overlapping sweeps can run up to ~64 transitions against the default MySQL pool size of 32.

`ActivationState::Pending` rows are serialized by `StreamGate::try_acquire`, but terminal-activation Phase 2 rows (`NotApplicable | Ready | Superseded` with `phase2 == Pending`) return before acquiring the gate. Two overlapping sweeps list the same page and can concurrently call `drive_phase2_attempt()` for the same transition, issuing duplicate Phase 2 seal/commit RPCs and double-counting `phase2_commits_repaired_total`. Both sweeps also pre-plan from independent `AllocationSnapshot` reads, so the wave-balancing guarantee does not hold across overlapping sweeps.

The fan-out also applies to drain/dead/suspect epoch replacements in `reconcile_single_transition`, bypassing the concurrency caps used by `MAX_CONCURRENT_FAILOVERS` and `MAX_REEXPANSIONS_PER_TICK` in the controller.

**Failure scenario:**
On a leader with a populated transition backlog, both `spawn_transition_loop` and the main controller pass wake near the same time and observe the same `limit = 32` page. The same `Superseded` transition row with pending Phase 2 is present in both pages; both call `drive_phase2_attempt()` concurrently. In MySQL mode, 64 concurrent transition tasks also exhaust the 32-connection pool, stalling lease renewal, API queries, and unrelated control RPCs.

**Suggested remediation:**
- Serialize `reconcile_sweep` across the two callers (mutex/turnstile) or make one loop the sole owner of transition sweeps.
- Keep wave concurrency below the MySQL pool size to leave headroom for lease renewal and client requests.
- Deduplicate/claim Phase 2 rows (e.g. keyed by `(stream_id, epoch, kind)` or via a metadata claim/lease) before driving `drive_phase2_attempt`, or acquire `StreamGate` for them too.
- Cap replacement concurrency separately from Epoch(0) creation fan-out.

## PRS-DS-002 — Single stale AllocationSnapshot used for the whole wave; errors silently swallowed

**Severity:** Medium

**Locations:**
- `components/stream-manager/src/store/epoch_reconciler.rs:664-694` (snapshot fetch + pre-planning)
- `components/stream-manager/src/metadata/mysql/streams.rs:294` (`allocate_initial_extent`)
- `components/stream-manager/src/metadata/raft/mod.rs:881` (`allocate_initial_extent`)
- `components/stream-manager/src/metadata/mysql/nodes.rs:187` / `components/stream-manager/src/metadata/raft/queries.rs:142` (`get_alive_nodes` filters only at read time)

**Problem:**
`get_allocation_snapshot()` returns the nodes that were `Alive` at one instant. Previously `pick_nodes()` fetched a fresh snapshot immediately before each stream's allocation. Now one snapshot is reused to pre-plan every Epoch(0) row in the wave (up to 32 streams). `allocate_initial_extent()` does not revalidate node liveness, so a node that transitions to `Draining` or `Dead` (heartbeat expiry, `IsolateNode`, failover) after the snapshot is still selected and committed as a replica for newly created streams. These streams then require a later sweep/drain recovery to be moved.

Additionally, both the snapshot fetch (`if let Ok(mut snapshot) = ...`) and per-stream reads (`let Ok(Some(stream_row)) = stream_res else { continue; }`) silently swallow metadata errors. A metadata/connection failure during pre-planning simply disables balancing with no warning or metric.

**Failure scenario:**
A stream-creation burst begins while an ExtentNode is being drained or has just stopped heartbeating. The wave pre-plans 32 streams from the snapshot taken just before the node state changes. Several streams are committed onto the draining/dead node; their `RegisterExtent` fails or lands on a draining node, and recovery is deferred to a subsequent replacement sweep.

**Suggested remediation:**
- Validate pre-planned replica addresses against current node liveness in the allocation transaction, or re-check them inside `allocate_initial_extent`/before registration.
- At minimum log a warning (and optionally increment a metric) when `get_allocation_snapshot()` or `get_stream()` fails during pre-planning so operators do not silently lose balancing.
- Consider bounding snapshot age or refreshing it when the wave is large.

## PRS-DS-003 — Pre-planned primary_counts are consumed for rows that never allocate

**Severity:** Low

**Locations:**
- `components/stream-manager/src/store/epoch_reconciler.rs:677-693`
- `components/stream-manager/src/allocator.rs:291-300` (`pick_from_snapshot_with_suspects`)

**Problem:**
`pick_from_snapshot()` increments `snapshot.primary_counts` for every Epoch(0) Pending row during pre-planning, before `reconcile_single_transition()` acquires `StreamGate` or re-reads the transition row. Rows that subsequently lose `try_acquire` (for example because a concurrent create request or overlapping sweep already owns the stream) or whose fresh transition row is no longer Pending never allocate, but their reserved primary count remains consumed in the in-memory snapshot. All later rows in the same wave skip that primary, skewing placement away from the intended balance.

**Failure scenario:**
Under concurrent `CreateStream` traffic or overlapping sweeps, half of the pre-planned Epoch(0) rows fail to acquire the stream permit. The remaining rows are distributed using primary counts that include the unplaced rows, producing avoidable primary imbalance for the wave.

**Suggested remediation:**
- Acquire per-stream permits and verify the fresh transition row is still `Pending` before consuming snapshot counts, or make pre-planning return reservations that are only committed when allocation proceeds.

## PRS-DS-004 — No regression test for dedup rule or concurrent Phase 2 path

**Severity:** Low

**Location:**
- `components/stream-manager/src/store/tests.rs:755-815` (only new store test)

**Problem:**
The added store test covers only the happy-path Raft Epoch(0) batch (24 streams, 8/8/8 primary balance). Two fragile behaviors introduced by this commit have no test coverage:
- The dedup rule described in the commit message: a terminal-activation Phase 2 row (e.g. `Superseded` Epoch(2)) must not shadow a newer `Pending` activation (Epoch(3)) for the same stream.
- Concurrent driving of Phase 2 rows and the MySQL batch placement path.

**Suggested remediation:**
Add focused tests asserting:
- Both the `Superseded` Epoch(2) row and the `Pending` Epoch(3) row survive the dedup filter and are processed in one sweep.
- Phase 2 rows are not driven twice when sweeps overlap (or that the chosen serialization prevents it).
