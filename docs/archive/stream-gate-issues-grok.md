# Code Review: Per-StreamId `StreamGate` and Epoch-Transition Simplification (`bc692f9`)

- **Reviewed commit:** `bc692f94cea76fe355bb2abf3df56b02e75ce900` (`refactor(stream-manager): add per-StreamId StreamGate and simplify epoch_transition state machine`)
- **Checked against:** `docs/plan/stream-manager-gate.md` and the `StreamManagerStore` call sites that mutate a stream
- **Line numbers:** refer to `HEAD` (`bc692f94cea76fe355bb2abf3df56b02e75ce900`)
- **Scope:** development phase. Stored `activation_state` values `2` (`Registering`) and `3` (`RegisterFailed`) do not need a read path or a migration.

## Verdict

`StreamGate` is ready to merge. Mutating lifecycle entry points acquire one `StreamPermit` per `StreamId`, and the `*_locked` helpers take `&StreamPermit`, so a stream cannot lock itself again. `reconcile_sweep` uses `try_acquire` and skips a stream that is already busy. `heartbeat_checker` reaches the gate through `seal_and_advance_epoch`.

The activation state machine in the same commit is not ready while readability is the priority. The plan, the enum, the SQL literals, and the schema comment each describe a different numbering, and `fail_activation` no longer fails the activation.

| Severity | Open | Fixed |
|----------|------|-------|
| P1 (blocker) | 0 | 0 |
| P2 | 0 | 2 |
| P3 | 0 | 1 |

---

## P2 Issues (One Numbering, One Name)

### P2-1 [P2] `[x] Fixed` `ActivationState` keeps the old discriminants, and the plan in this commit documents a different set

**Where:**
- `components/stream-manager/src/metadata/types.rs:114-146` (`ActivationState::as_u8` / `from_u8`)
- `docs/plan/stream-manager-gate.md:70-74` (plan numbering)
- `components/stream-manager/migrations/V1__initial_schema.sql:84-88` (column comment)
- SQL literals that hard-code the old `Ready` / terminal set:
  - `components/stream-manager/src/metadata/mysql/discovery.rs:83, 98, 106, 222, 370, 411, 449, 609, 667, 707` (`activation_state = 4`)
  - `components/stream-manager/src/metadata/mysql/epoch_transition.rs:599`
  - `components/stream-manager/src/metadata/mysql/mod.rs:210`
  - `components/stream-manager/src/metadata/mysql/node_metrics_and_lease.rs:286`
  - `components/stream-manager/src/metadata/mysql/progress_flush_and_gc.rs:612, 629` (`activation_state IN (0, 4, 5)`)

**What is wrong:**
The enum stores:

| Variant | Code in `as_u8` | Code in `docs/plan/stream-manager-gate.md` |
|---------|-----------------|--------------------------------------------|
| `NotApplicable` | 0 | 0 |
| `Pending` | 1 | 1 |
| `Ready` | 4 | 2 |
| `Superseded` | 5 | 3 |

The enum comment says `4` and `5` exist so old rows stay readable. The plan written in the same commit assigns `Ready = 2` and `Superseded = 3`, in declaration order, with no hole. `V1__initial_schema.sql` still comments the column as `1=Allocated, 2=Registering, 3=RegisterFailed, 4=Ready, 5=Superseded` and says a row is terminal when `activation_state IN (0, 4, 5)`.

Discovery, epoch lookup, node metrics, and GC then repeat the magic `4` instead of `ActivationState::Ready.as_u8()`. A later edit that follows the plan and stores `Ready` as `2` will hide every successor from `DescribeStream` / `Seek` until those predicates move with it.

**Fix direction:**
- Store `NotApplicable = 0`, `Pending = 1`, `Ready = 2`, `Superseded = 3`.
- Replace every `activation_state = 4` and `IN (0, 4, 5)` predicate with `Ready.as_u8()` and the terminal set derived from `as_u8`.
- Rewrite the `epoch_transition` comment in `V1__initial_schema.sql` to the four live values.
- Make `docs/plan/stream-manager-gate.md` and `ActivationState` the same table. Drop the sentence about preserving old discriminants.

**Test to add:** One assertion, shared by the MySQL and Raft conformance tests, that `ActivationState::as_u8` is `0, 1, 2, 3` in declaration order and that a `Ready` row is visible to `describe_stream_extents`.

---

### P2-2 [P2] `[x] Fixed` `fail_activation` stays in `Pending`, and nearby comments still describe `Registering` / `RegisterFailed`

**Where:**
- `components/stream-manager/src/metadata/mysql/epoch_transition.rs:635-676` (`fail_activation` writes `ActivationState::Pending`)
- `components/stream-manager/src/metadata/raft/apply.rs:2043-2071` (`apply_fail_activation`, same CAS target)
- `components/stream-manager/src/metadata.rs:1137` and `components/stream-manager/src/metadata/raft/mod.rs:1632` (facade of the same name)
- `components/stream-manager/src/metadata/types.rs:283-286` (`lease_age_ms` still says the field updates on entry to `Registering`)
- `docs/plan/stream-manager-gate.md:89` (the plan already asks for `record_activation_failure`)
- `tests/failover_and_readiness/readiness_and_registration.rs:553-559` (test name still says `RegisterFailed` and an expired `Registering` claim)

**What is wrong:**
`fail_activation` requires `activation == Pending` and CAS-es back to `Pending`, incrementing `register_attempts` and storing `last_error`. Callers that read the name expect a transition into a failed state. The plan already names the replacement `record_activation_failure`. `lease_age_ms` still documents the removed registration lease.

**Fix direction:**
- Rename `fail_activation` / `apply_fail_activation` / `CmdFailActivation` to `record_activation_failure` across MySQL, Raft apply, and `MetadataStore`.
- Rewrite the `lease_age_ms` comment to match whatever still updates `lease_updated_at` (or stop updating that column if nothing reads it).
- Rename `reconciler_recovers_register_failed_and_expired_claim_transitions` to the `Pending` recovery it actually runs.

**Test to add:** Keep the existing assertion that a recorded registration error leaves `activation == Pending`, `register_attempts == 1`, and `last_error` set. The test name should say that.

---

## P3 Issues (`StreamGate::try_acquire` Cleanup)

### P3-1 [P3] `[x] Fixed` `try_acquire`'s failure path cannot see `strong_count() == 0`

**Where:**
- `components/stream-manager/src/store/stream_gate.rs:102-132` (`StreamGate::try_acquire`)

**What is wrong:**
On `try_lock_owned` failure the comment says the `Arc` was already dropped and the map entry can be removed when `strong_count() == 0`. The local `mutex: Arc<...>` is still in scope for that whole `Err` arm, so the count is at least 1 and the `remove` never runs. After the function returns, that `Arc` drops. If the holder dropped in the same window, the map keeps a dead `Weak` until the next `acquire` for that `StreamId` overwrites it. The mutex itself is freed. The comment describes a cleanup that this function cannot perform.

`try_acquire` also says it returns `None` when another task is queued. `tokio::sync::Mutex::try_lock_owned` fails only while the lock is held, so a task waiting in `acquire` is covered only because the holder still owns the lock.

**Fix direction:**
- Drop the local `Arc` before taking the shard lock, then remove the entry when `strong_count() == 0`.
- Or delete the `Err` cleanup and the comment, and let the next `acquire` replace a dead `Weak`, which is what happens today.
- Say that `None` means the lock is currently held.

**Test to add:** Hold a permit, call `try_acquire` for the same id, drop the permit inside that call's failure path (the holder drops before `try_acquire` returns), then assert `active_entries() == 0` if the cleanup is kept. If the cleanup is deleted, assert the next `acquire` still succeeds and `active_entries()` returns to 0 after that permit drops.
