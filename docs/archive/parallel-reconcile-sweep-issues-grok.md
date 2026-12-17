# Code Review: Parallel `reconcile_sweep` and Wave-Balanced `Epoch(0)` Placement (`865c355`)

- **Reviewed commit:** `865c35546519141ee4075b4128faff550fa87e21` (`perf(stream-manager): parallelize reconcile_sweep with wave-balanced Epoch(0) placement`)
- **Checked against:** `docs/plan/parallel-reconcile-sweep.md`, `StreamManagerStore::reconcile_sweep`, and `Allocator::pick_from_snapshot`
- **Line numbers:** refer to `HEAD` (`865c35546519141ee4075b4128faff550fa87e21`)

## Verdict

The wave is structured correctly. `Pending` rows are deduplicated per `stream_id`, Phase 2 rows are left in the wave so a superseded epoch cannot hide its successor, and `pick_from_snapshot` advances `primary_counts` before the next pick. `reconcile_sweep_places_epoch0_batch_concurrently_with_balanced_primaries` checks the outcome that matters: 24 `Epoch(0)` streams become `Epoch(1)` `Ready` in one sweep with an `8/8/8` primary split, and each mock extent node is registered 24 times.

Two placement paths still drop the balance or freshness the commit is there to provide. The MySQL pool is not the problem: `allocate_initial_extent` commits its transaction before `RegisterExtent`, and the default pool size is 32, matching `TRANSITION_SWEEP_BATCH_SIZE`.

| Severity | Open | Fixed |
|----------|------|-------|
| P1 (blocker) | 0 | 0 |
| P2 | 2 | 0 |
| P3 | 3 | 0 |

---

## P2 Issues (Placement Freshness and the Snapshot Fallback)

### P2-1 [P2] `[ ]` Wave plans are applied under the permit without a liveness check

**Where:**
- `components/stream-manager/src/store/epoch_reconciler.rs:648-694` (one `get_allocation_snapshot`, then `pick_from_snapshot` for every `Epoch(0)` index)
- `components/stream-manager/src/store/epoch_reconciler.rs:736-752` (re-read under `StreamPermit`)
- `components/stream-manager/src/store/epoch_reconciler.rs:851-853` (the stored plan is passed through)
- `components/stream-manager/src/store/epoch_reconciler.rs:161-163` (`Some(plan)` is used as the replica set)

**What is wrong:**
`pick_from_snapshot` runs before `StreamGate::try_acquire`. `reconcile_single_transition` then re-reads the transition, but a `Some(plan)` still supplies `stream_row` and `replicas` with no second look at `SuspectRegistry` or node liveness. The per-stream fallback in the `None` arm calls `Allocator::pick_nodes` at drive time, which is the fresher read.

A node that dies or becomes suspect after the snapshot is still written as a primary for every stream already planned onto it. `RegisterExtent` failure leaves those rows `Pending`, so the next wave can repair them, and one dead node can fail the whole batch of 32.

**Fix direction:**
- Under the permit, drop `preplanned` when any planned address is no longer `Alive` or is suspect, and call `pick_nodes` instead.
- Keep the in-memory `primary_counts` update for the picks that are still used, so the rest of the wave stays balanced.

**Test to add:** Plan a 3-node wave, mark one planned primary `Dead` (or suspect) before the task runs, and assert that stream is placed on the surviving nodes rather than allocated onto the dead address.

---

### P2-2 [P2] `[ ]` A failed allocation snapshot fans the wave out through uncoordinated `pick_nodes`

**Where:**
- `components/stream-manager/src/store/epoch_reconciler.rs:664-694` (`if !epoch0_indices.is_empty() && let Ok(mut snapshot) = ...`)
- `components/stream-manager/src/store/epoch_reconciler.rs:164-193` (`preplanned == None` calls `pick_nodes`)

**What is wrong:**
`Err` from `get_allocation_snapshot` leaves every `preplanned` slot `None`. The wave still runs `join_all`. Each `Epoch(0)` task then calls `pick_nodes`, and each call reads the same committed `primary_counts`. Every stream in that wave can select the same primary. That is the imbalance `pick_from_snapshot` exists to prevent, and the failure is not logged.

`get_stream` errors inside the `Ok(snapshot)` arm have the same shape for that one index: `continue` leaves the slot `None`, and that task calls `pick_nodes` without seeing the wave's in-memory counts.

**Fix direction:**
- On snapshot failure, log the error and drive that page sequentially through `pick_nodes` (one stream at a time, so each pick observes the previous commit).
- When one `get_stream` fails, leave that stream for the next sweep instead of placing it beside a wave that already reserved primaries in memory.

**Test to add:** A metadata double whose `get_allocation_snapshot` returns an error, with three alive nodes and several `Epoch(0)` streams. Assert the sweep either places them sequentially with a balanced primary split, or places none of them in that call.

---

## P3 Issues (Comments, Startup Batch, Overlapping Sweeps)

### P3-1 [P3] `[ ]` Dedup is documented as oldest-created, and the query orders by `updated_at`

**Where:**
- `components/stream-manager/src/store/epoch_reconciler.rs:630-635` ("preserving oldest-first order")
- `components/stream-manager/src/metadata/mysql/epoch_transition.rs:498` (`ORDER BY updated_at ASC LIMIT ?`)
- `components/stream-manager/src/metadata/raft/queries.rs` (`list_non_terminal_transitions`, same `updated_at` order)

**What is wrong:**
`seen_activation_streams.insert` keeps the first `Pending` row in page order and drops the rest for that `stream_id`. The page is ordered by `updated_at`, not `created_at`. `record_activation_failure` bumps `updated_at`, so the row that is kept is the one least recently retried. That is the right retry policy. The comment says oldest-first, which a later edit can "correct" into creation order and then starve rows that have already been retried.

**Fix direction:**
- Say that dedup keeps the least-recently-updated `Pending` row per `stream_id`, matching `ORDER BY updated_at ASC`.

**Test to add:** Two `Pending` rows for one stream, the newer `created_at` having the older `updated_at`. One sweep must drive the older-`updated_at` row.

---

### P3-2 [P3] `[ ]` Startup reconciliation still sweeps 16 while the controller sweeps 32

**Where:**
- `components/stream-manager/src/controller/stream_controller.rs:34-37` (`TRANSITION_SWEEP_BATCH_SIZE = 32`)
- `components/stream-manager/src/controller/stream_controller.rs:130` and `:165-168` (both controller call sites use the constant)
- `components/stream-manager/src/store/startup_and_register.rs:48` (`reconcile_sweep(16)`)

**What is wrong:**
The first leadership pass after a crash or lease acquisition uses a different wave size from the steady-state transition loop. A backlog left by the previous leader drains in pages of 16, then the loop switches to 32.

**Fix direction:**
- Call `reconcile_sweep` from startup with `TRANSITION_SWEEP_BATCH_SIZE` (or one shared constant next to the sweep).

**Test to add:** None beyond the existing startup repair test, once the literal `16` is gone.

---

### P3-3 [P3] `[ ]` The transition loop and the failure pass both sweep, and both now fan out

**Where:**
- `components/stream-manager/src/controller/stream_controller.rs:111-154` (`spawn_transition_loop`)
- `components/stream-manager/src/controller/stream_controller.rs:162-168` (`reconcile_failures_and_transitions`)
- `components/stream-manager/src/controller/mod.rs:208-217` (transition loop is running for the whole leadership)
- `components/stream-manager/src/controller/mod.rs:462-464` (the fenced reconcile pass also calls `reconcile_failures_and_transitions`)

**What is wrong:**
Both tasks call `reconcile_sweep(32)` for the same leader. `StreamGate::try_acquire` makes the overlap safe: the loser returns before `allocate_initial_extent`. Each call still takes its own allocation snapshot and spawns a 32-wide `join_all`. The overlap existed at batch size 16. The new fan-out makes the duplicate wave larger.

**Fix direction:**
- Leave `Epoch(0)` / `Pending` / Phase 2 sweeps to `spawn_transition_loop`.
- Keep `reconcile_failures_and_transitions` on dead-primary and quorum recovery only.

**Test to add:** A controller test that one leadership tick does not enter `reconcile_sweep` twice. The existing 24-stream balance test already covers a single sweep.
