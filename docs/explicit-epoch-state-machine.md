# Explicit Epoch State Machine for StreamManager Seals

## Context

Seal state today is smeared across unrelated columns — `primary_ready` and `commit_pending` on `extent`, `epoch_sealed` and `epoch` on `stream` — and every recovery path (`ensure_epoch_primary_ready`, `classify_register_failure` with its 3 call sites, `repair_unready_extents`, `repair_pending_seal_commits`, heartbeat `should_reopen_sealed_only`) re-derives "where is this transition?" by probing those bits differently. This is the direct cause of ordering-bug classes like the duplicate-seal race in `docs/failover-latency.md`.

Key insight: the bits encode **two orthogonal axes**, not one linear lifecycle:

- **Activation** — the successor extent of a new epoch is registered and visible (`primary_ready`)
- **Phase 2 finalization** — `SealCommit` delivered for the sealed predecessor extent (`commit_pending`)

They proceed independently (Phase 2 can land before/after Ready; a superseded unready epoch still needs its Phase 2). One row, two state columns.

## Design

Schema is edited **in place in `V1__initial_schema.sql`** — no new migration file, no backfill: this is still development phase with a single migration, and existing dev databases are simply recreated. SM-internal only; no EN or wire changes.

- `epoch_transition`: PK surrogate `id`, `UNIQUE(stream_id, epoch, kind)`
  - `kind`: `Advance` (includes initial creation, `prev_extent_id IS NULL`) | `SealOnly` (epoch sealed in place, no successor — hence the kind in the unique key)
  - `prev_extent_id`, `prev_start_offset`, `prev_end_offset` (authoritative seal point for Phase 2 redelivery)
  - `new_extent_id` (NULL for SealOnly)
  - `activation_state`: `Allocated | Registering | RegisterFailed | Ready | Superseded | NotApplicable`
  - `phase2_state`: `Pending | Committed | NotApplicable`
  - `register_attempts`, `phase2_attempts`, `last_error`, `owner` (REGISTERING claim holder), `version` (CAS guard), `created_at`, `updated_at`
  - Terminal = activation in {Ready, Superseded, NotApplicable} AND phase2 in {Committed, NotApplicable}
- `epoch_transition_event` (append-only): `(stream_id, epoch, kind, axis, from_state, to_state, reason, actor, created_at)` — one row per transition, inserted in the same tx as the CAS update. This is the per-transition timeline for diagnosis.
- Rust enums follow existing `ExtentState`/`NodeState` conventions (`as_u8`/`from_u8`) in [metadata.rs](components/stream-manager/src/metadata.rs), plus one exhaustive `can_transition(axis, from, to)` function unit-tested over the full table.

### State diagrams

```mermaid
stateDiagram-v2
    [*] --> Allocated
    Allocated --> Registering: "claim (CAS + owner)"
    RegisterFailed --> Registering: "reclaim"
    Registering --> Ready: "all ACKs + epoch still current"
    Registering --> RegisterFailed: "register error"
    Registering --> RegisterFailed: "lease expired"
    Allocated --> Superseded: "winner or reallocate advanced epoch"
    Registering --> Superseded: "winner or reallocate advanced epoch"
    RegisterFailed --> Superseded: "winner or reallocate advanced epoch"
    Ready --> [*]
    Superseded --> [*]
```

Phase 2 axis (shown for Advance rows; SealOnly rows are born `activation = NotApplicable`):

```mermaid
stateDiagram-v2
    [*] --> Pending: "created in bump tx"
    Pending --> Committed: "all live old replicas ACK (or none live)"
    Committed --> [*]
```

## Implementation steps

1. **Schema (in place)** — edit [V1__initial_schema.sql](components/stream-manager/migrations/V1__initial_schema.sql) directly: add `epoch_transition` + `epoch_transition_event` tables with indexes (unique `(stream_id, epoch, kind)`, sweep index `(activation_state, phase2_state, updated_at)`, event index `(stream_id, epoch, kind)`), and remove `primary_ready` + `commit_pending` columns and `idx_state_ready` / `idx_commit_pending` indexes from `extent`, plus `stream.epoch_sealed`. No `V2` migration, no backfill — dev/test databases are recreated from the updated V1 (note this in the change description so anyone with a running dev cluster resets their DB).

2. **Metadata layer** — new [epoch_transition.rs](components/stream-manager/src/metadata/epoch_transition.rs); row creation inside the existing txs so a transition can never be missing for a committed bump:
   - `bump_epoch_and_seal_allocate_inner` in [epoch_seal.rs](components/stream-manager/src/metadata/epoch_seal.rs): insert `Advance` row (`Allocated`, phase2 `Pending` + seal point) in the same tx as successor extent + replica inserts. Phase 2 ownership rule: if a row for the predecessor epoch already has phase2 `Pending` for the same `prev_extent_id` (SealOnly or superseded-unready cases), set the new row `NotApplicable`.
   - `bump_epoch_if_unready`: mark old `Advance` row `Superseded`, insert new row, same tx.
   - `seal_epoch_only` in [extent_lifecycle.rs](components/stream-manager/src/metadata/extent_lifecycle.rs): insert `SealOnly` row (activation `NotApplicable`, phase2 `Pending`).
   - `create_stream_with_initial_extent`: insert `Advance` row with prev NULL, phase2 `NotApplicable`. Keep current rollback-on-register-failure semantics for creation in this iteration.
   - CAS methods: `claim_activation`, `fail_activation`, `mark_ready` (replaces `mark_extent_primary_ready_if_current`, keeping its stream-row-lock + still-current guard), `complete_phase2` (replaces `clear_extent_commit_pending`); each guarded by `state = expected AND version = seen`, bumps `version`, writes the event row in the same tx. CAS miss = log + metric, never silent.

3. **Reconciler** — new `drive_transition` + `reconcile_sweep` in [startup_and_register.rs](components/stream-manager/src/store/startup_and_register.rs) successors / new [epoch_reconciler.rs](components/stream-manager/src/store/epoch_reconciler.rs):
   - `Allocated|RegisterFailed` → claim (`→Registering`, attempts++, owner) → `register_epoch_replicas` ([startup_and_register.rs](components/stream-manager/src/store/startup_and_register.rs)) → `→Ready`, or `→RegisterFailed` with `last_error`.
   - `Registering` + lease expired (`updated_at` older than ~5 s vs 1 s register timeout) → `→RegisterFailed(reason=lease_expired)`; fresh claim → no-op for other drivers.
   - activation terminal + phase2 `Pending` → existing delivery in [seal_phase2.rs](components/stream-manager/src/store/seal_phase2.rs) → `→Committed`.
   - Unready-with-dead/draining-replica check from today's `repair_unready_extents` becomes a pre-step: supersede via `bump_epoch_if_unready` instead of registering onto a dying node.
   - Triggers, all calling the same driver: seal-path success/failure exits in [seal_advance.rs](components/stream-manager/src/store/seal_advance.rs) (this makes the failover-latency §1 ordering structural: activation `Ready` is reached before Phase 2 is driven on the success path, and every failure exit leaves a `Pending` row for the sweep), stale-seal requests (kick + bounded wait via `await_ready` polling the row — replaces `ensure_epoch_primary_ready` loop and `confirm_already_advanced_epoch` call sites), heartbeat tick in [heartbeat_checker.rs](components/stream-manager/src/heartbeat_checker.rs) (replaces the two repair scans), SM startup in `reconcile_on_startup`.

4. **Delete implicit-state machinery** — `classify_register_failure` and its 3 match sites (outcome now read from the row + CAS results), `get_unready_mutable_extents` / `get_commit_pending_extents` queries (replaced by transition queries), `ensure_epoch_primary_ready`, `repair_unready_extents`, `repair_pending_seal_commits` bodies. Extract the shared register→mark sequence from the 3 duplicated tails into the reconciler's claim path.

5. **Visibility switch-over** — discovery queries in [discovery.rs](components/stream-manager/src/metadata/discovery.rs) (10 `primary_ready = 1` sites) join `epoch_transition` on `kind = Advance AND activation_state = Ready`; internal queries (`get_mutable_extent`) intentionally keep seeing `Allocated` successors (seal logic needs them) — document that internal/published split at the query sites. Replace `stream.epoch_sealed` reads ([streams.rs](components/stream-manager/src/metadata/streams.rs), heartbeat `should_reopen_sealed_only`) with existence of a `SealOnly` row for the current epoch. The columns/index removals themselves already land with step 1 (single in-place V1 edit, no staged migration); update extent inserts in [extent_lifecycle.rs](components/stream-manager/src/metadata/extent_lifecycle.rs) and [streams.rs](components/stream-manager/src/metadata/streams.rs) to stop writing them.

6. **Diagnosis surface**
   - Metrics in [metrics.rs](components/stream-manager/src/metrics.rs): transition counters by (axis, from→to), CAS-miss counter, stuck gauge by state (non-terminal rows with `updated_at` age over threshold, computed on sweep).
   - Structured info log on every CAS transition (stream, epoch, kind, axis, from→to, actor, attempt).
   - `lsctl` describe output: latest transition row + recent events per stream, so "why is this stream stuck?" is one command.

7. **EN-side (optional follow-up, not required)**: replace `is_epoch_sealed` bool checks with an explicit lifecycle enum in EN role state. SM machine delivers the diagnosability win alone; EN is volatile and already serialized by the single-writer `StreamOps` pipeline, so defer unless EN-side seal diagnosis proves painful.

## Sequencing with failover-latency

Land `docs/failover-latency.md` §1/§2 first (small, targeted), then this machine — or fold §1 into step 3 (Ready-before-Phase2 by construction) and skip the intermediate reordering. Do not do both reorderings independently in the same change set. Client-side §2 poll remains valuable either way (visibility race on the preserved-primary path).

## Verification

- Unit: exhaustive `can_transition` table test; CAS win/lose tests in metadata.
- Model tests: seed a transition in each non-terminal state, run `drive_transition`, assert progress to terminal (or correct waiting claim behavior) — parameterized over states, replacing scenario-specific reasoning.
- Update existing suites touching deleted helpers: `mark_extent_primary_ready` callers in tests (e.g. [sigterm_and_shutdown_durability.rs](tests/node_isolation/sigterm_and_shutdown_durability.rs)) move to a test helper that CAS-es to `Ready`; run `failover_and_readiness` + `node_isolation` suites.
- Crash-resume: kill-SM-mid-seal integration cases (existing chaos/failover tests cover the windows; assert via transition row state that resume path taken is the expected one).
- Live bench regression: A1/A3/A5 `en-tx2` cases per `docs/sla.md` — RTOs unchanged vs pre-refactor baseline, no new `confirming primary readiness` duplicates.
- `cargo fmt` / `clippy` clean per AGENTS.md (Google Rust Style Guide).

## Out of scope

- Wire protocol and EN seal handlers; Phase 1 quorum resolution ([seal_resolution.rs](components/stream-manager/src/store/seal_resolution.rs)); replica picking/allocation policy; client seal fast path for primary loss.
- Changing creation rollback semantics, SealOnly reopen eligibility rules (extent-state based checks stay; only the `epoch_sealed` bit source changes).
