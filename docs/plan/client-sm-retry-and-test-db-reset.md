# StreamManager retries, idempotent stream creation, and MySQL test resets

Status: proposed. Baseline: `d269cef8`. No implementation changes are part of this plan.

## Evidence and scope

The [failing CI job](https://github.com/lizhanhui/lake-stream/actions/runs/51911890760/job/160498854356)
timed out waiting for the `CreateStream("m1-rf2-mem")` response after `en3.stop()`.
The request had entered the client writer queue. The timeout does not establish whether
StreamManager (SM) received it, committed it, or sent a response. It occurred before
`wait_stream_ready` and the RF=2 drain assertion.

Before the timeout change, ten consecutive local runs passed. Instrumented successful
runs took roughly 4–17 ms for that create RPC, even when database setup took seconds.
MySQL contention is a hypothesis, not a confirmed cause. `d269cef8` raised the shared
request default from 2 s to 5 s and added retries to `create_stream` and `open`.
Neither change resolves an ambiguous commit.

For a recurrence, correlate client enqueue, response wait, SM handler entry, pool
acquisition, transaction execution, commit, and response dispatch by connection and
request ID. Record reset and startup migration times separately. Do not infer RPC
latency from total test duration or change global timeouts again without measurements.

## Delivery order

1. Centralize transport handling and bound retries. Until Phase 2, do not replay a
   create whose outcome is unknown.
2. Implement durable create receipts on **both** backends before enabling automatic
   replay of ambiguous creates. Ship these two phases together if the interim
   single-attempt behavior is undesirable.
3. Evaluate test database resets independently. This work can run in parallel;
   keep the reset allowlist synchronized with Phase 2's schema.

## Phase 1 — Separate connection eviction from operation replay

### Transport and deadline contract

Introduce a private `ClusterClient` helper in `components/client/src/cluster/mod.rs`.
It takes an absolute deadline, an attempt limit, a replay policy, and an operation
that receives the selected `Arc<StreamClient>` and its remaining RPC budget.
Keep route updates and interpretation of domain errors in the calling method.

- Establish one deadline at the operation boundary. Preserve explicit caller
  deadlines, including `wait_stream_ready`; otherwise use the configured request
  budget for a logical SM call. Do not multiply that budget by endpoint count.
  For compound operations, pass the remaining budget through all SM phases and
  backoff. Keep the existing recovery-specific budget explicit.
- Cap attempts at `sm_retry_attempts()` and reserve time for another endpoint when
  replay is permitted, e.g. divide remaining time by remaining attempts. Give a
  non-replayable request the full remaining budget. Stop when no budget remains.
- Call `get_sm_client(Some(attempt_deadline))`; it already scans endpoints and
  serializes access to the cached connection. Recompute remaining time after
  acquisition. Bound admission, connect, writer enqueue and response wait.
  Thread explicit budgets through `stream_client/{admin,data}.rs`; do not reset
  the clock inside an RPC or wrap a whole retry loop in another retry loop.
- Distinguish connect failures (including `StorageError::Io`) before dispatch
  from a timeout or disconnect after possible dispatch. A failed connect can
  rotate safely even for writes. If dispatch cannot be ruled out, treat the
  outcome as unknown. Do not classify errors by matching message strings.
- On transport failure, invalidate **only the failed session** via
  `invalidate_sm_client_if`, including on the last attempt. Do not evict a newer
  connection installed by another task. Keep invalidation bounded even if a
  concurrent reconnect holds the slot lock. Preserve pending-waiter cleanup on
  cancellation. A server rejection or a healthy but pending stream is not a
  broken connection.
- Return the last meaningful error. Preserve `StreamReadyTimeout` when readiness
  expires; do not convert it into a reason to replay `open` or `CreateStream`.
  Make `with_request_timeout` effective for already-connected clients as well as
  lazy ones, or restrict configuration to before connection establishment.

### Replay policy and call sites

- **Reads:** migrate `describe_stream`, `describe_stream_by_name`, `seek_extent`,
  `stream_trim_offset`, `ping_sm`, and both `query_primary_offset` SM fallbacks in
  `cluster/admin.rs`. Keep the live-primary query distinct from SM estimates.
- **Compound reads:** use the same transport path for initial and follow-up seeks
  in `cluster/read.rs::read_single_extent` and the SM lookup in `lookup_timestamp`.
  Keep readiness polling, rollover re-seeks, EN reconnects and hedged reads in
  their existing layers. Remove redundant transport retries; a new poll is for
  changed stream state, not another full round of retries after exhaustion.
- **Fenced writes:** retry only the `seal` RPC in `seal_for_recovery` and
  `seal_and_update_route` with the **original** expected epoch. Never restart
  recovery by reading a newer epoch and sealing that instead. Preserve successor
  validation and the direct primary tail read. Retry `fence_wal_writer` with the
  original token and minimum committed end. Check append retry loops for nested
  timeout amplification.
- **Strict creation:** `create_stream` and `create_managed_wal_stream` must not
  adopt a stream by name. Before durable receipts, invalidate and propagate an
  ambiguous transport error without resending the mutation. After Phase 2,
  replay only with the original creation ID and specification.
- **Open:** split the cluster-level describe/create/resolve/readiness flow instead
  of retrying `StreamClient::open` as a unit. Preserve its existing by-name
  adoption semantics. After an ambiguous create, re-describe within the same
  deadline; absence alone does not prove the original request cannot commit.
  Do not issue another unkeyed create or wait twice for readiness.
- **Delete:** preserve strict `UnknownStream` for an initially missing stream.
  After possible dispatch, do not blindly replay or turn `UnknownStream` into
  proof of success. Evict the failed session, clear the uncertain cached route
  and surface the ambiguous failure. A separate ensure-absent API is out of scope.

### Acceptance tests

Use scripted SM peers in `components/client/src/tests.rs` that reply normally
until the specific opcode under test, then drop, delay, or withhold the response.

- Verify failover for each seal path, offset fallback, initial/follow-up seeks,
  timestamp lookup and fencing. Assert exact request counts and unchanged
  epoch/token arguments, including a lost reply after a successful seal.
- Check single- and multi-endpoint exhaustion, connection refusal, final-attempt
  eviction, concurrent replacement, cancellation, and non-retryable server errors.
  Verify the next call reconnects and no pending waiter leaks.
- Test deadline exhaustion during slot contention, connect, enqueue, response
  wait and readiness polling. Cover `new` and `connect` with short timeouts.
- Test lost create/delete replies and `open` while placement is pending. Update
  the existing create timeout regression to reflect the Phase 1 policy, then
  require same-ID replay in Phase 2.

Run `cargo test -p client`, `cargo test --test multi_sm_failover`, and
`cargo test --test raft_multi_sm_failover` with isolated fixtures.

## Phase 2 — Make `CreateStream` replay safe across SM failover

### Identity and results

Generate one random 128-bit creation ID **outside** the retry loop for each
logical create, including the create branch of `open`. Reuse it across reconnects,
forwarding and leader changes. A transport `request_id` or WAL `writer_token` is
not a creation ID. A new public create invocation gets a new ID; retries across
caller restarts require a caller-retained ID and are outside this initial API.

Persist a receipt keyed by creation ID with the original `StreamId`, immutable
normalized creation specification and deletion status. Include name, RF, storage
class, timestamp type, every resolved `ExtentPolicy` field, and **initial** writer
token. Compare the original specification, not mutable stream state after fencing.
Validate the request and normalize defaults consistently before either backend.

1. New ID and available name: atomically create the stream, sequence, initial
   transition/event and receipt. Only this path allocates a new logical stream.
2. Same ID and specification, live stream: return the original `StreamId` without
   adding transitions, changing writer ownership, or restarting placement.
3. Same ID with a different specification or name: return `InvalidRequest`.
4. Different or absent ID with an occupied name: return `StreamAlreadyExists`.
   An absent ID retains single-shot semantics; reject malformed IDs.
5. On deletion, atomically mark the receipt deleted with the metadata removal.
   A delayed matching replay returns `UnknownStream` for the original ID, even
   after name reuse. Never recreate the stream or adopt its replacement.

Retain deleted receipts independently of epoch GC. This costs one record per
keyed creation, including deleted streams. Measure growth; introducing expiry
requires a separate bounded replay contract. A keyed retry cannot guarantee
delivery within the deadline, only that a committed create is not applied twice.

### Implementation

- **RPC and client:** add an optional 16-byte creation ID to `CreateStream` in
  `components/rpc/flatbuffers/protocol.fbs`, validate its size and update
  `frame/header.rs` and the data/seal codecs. Regenerate bindings through the
  normal build. Pass the ID through `stream_client/data.rs`, cluster creation
  and `open`. Verify SM forwarding preserves it. Enable replay only when all
  participating SMs support receipts; an older SM may silently ignore a new field.
- **SM API:** thread the ID through `store/node_and_stream_handlers.rs` and
  `metadata.rs`. Replace the mandatory `(StreamId, EpochTransitionRow)` result
  for declarative creation with `Created { stream_id, transition }` or
  `Replayed { stream_id }`. Adapt callers and tests. Wake the controller only
  for a new declaration. Never fabricate or require a retained epoch-zero row.
- **MySQL:** edit `components/stream-manager/migrations/V1__initial_schema.sql`
  in place. Add an allowlisted `stream_create_receipt` table with a `BINARY(16)`
  primary key and indexed stream ID. In `metadata/mysql/streams.rs` serialize
  competing claims using unique constraints and transactional reads. Resolve
  ID conflicts before name conflicts, including concurrent inserts. Roll back
  losing writes and re-read committed state before classifying a race. Update
  deletion in the same transaction; do not cascade-delete receipts.
- **OpenRaft + RocksDB:** production creation uses `CmdDeclareStream` →
  `build_cmd_declare_stream` → `apply_declare_stream`, **not** the synchronous
  `CmdCreateStream` / `apply_create_stream` path. Update `flatbuffers/sm_raft.fbs`
  and `metadata/raft/{types,mod,apply,schema}.rs`, including `RaftResponse`.
  Store the creation ID in `StoredStream` and `StreamRecord::{encode,decode}`
  for deletion lookup; initialize it as absent for unkeyed records. Persist
  receipts in a dedicated state-machine column family included in DB opening,
  snapshot creation and installation. Check receipts before allocating counters
  and commit all state changes in one write batch. Keep apply deterministic.

### Acceptance tests

Run the **same** cases against live MySQL and Raft, not just Raft mocks:
concurrent identical requests, competing IDs for one name, conflicting specs,
unkeyed duplicates, pending and ready streams, writer-token advancement,
transition GC, deletion and name reuse. Assert one logical stream, one initial
transition/event and no mutation on replay. Verify rollback and restart durability.

Exercise the wire codec and forwarding. Drop a reply **after commit**, switch
leaders and verify the original ID is returned. Repeat after snapshot install.
Cover strict topic/WAL creation separately from `open` and ATG adoption.

Run `cargo test -p rpc`, `cargo test -p client`, `cargo test -p stream-manager`,
`cargo test --test stream_management`, and both multi-SM suites from Phase 1.

## Phase 3 — Evaluate a safe MySQL test reset

### Guardrails before optimization

`tests/support/mod.rs::clean_database` currently drops a known set of tables and
migrates SM metadata. `StreamManager::start` also calls `store.migrate()`; changing
the test helper does not remove startup migration work. `TRUNCATE` is DDL and
implicitly commits. Neither faster setup nor fewer RPC timeouts are assumed.

- Run destructive fixtures only against an explicitly selected disposable test
  database. Provision a separate schema per concurrent test process and propagate
  it to every fixture and subprocess. Reject a missing or mismatched target before
  dropping, truncating or deleting anything. Keep tests sharing a schema serialized
  through teardown; a process-local `OnceCell` or a lock around reset alone does
  not isolate simultaneous tests.
- Use a static, reviewed allowlist for both cold and warm resets. Never turn
  `information_schema` results into a list of tables to clear. Leave unrelated
  tables and the separately managed `partition_manager` schema untouched.
  Include `stream_create_receipt` when Phase 2 lands.
- Keep `clean_database_full` for first use, migration tests and recovery. Track
  initialization per database, not per runtime; do not reuse pools across Tokio
  test runtimes. Validate expected tables and migration history/checksums for
  SM and any initialized broker schema before reuse. Preserve both history tables
  on the warm path. Missing tables, schema drift or interrupted resets require
  a cold reset of the owned schema before reuse.
- Reset children before parents (`broker_partition` → `broker_topic`,
  `broker_group_member` → `broker_consumer_group`). Prefer keeping foreign-key
  checks enabled. If a truncate experiment needs them disabled, use one dedicated
  connection, restore its prior setting and discard it on error or cancellation.
- Restore the initial `stream_manager_leadership` row (`id=1`, empty owner and
  peer, expired lease, zero generation and no schedule intent). For an initialized
  broker restore `broker_producer_id_block(id=1, next_producer_id=1000)`.
  Preserve fresh auto-increment behavior for streams, transitions/events,
  broker bindings and ATG epochs. Return a fresh `MetadataStore` only after
  validating the reset.

### Experiment and decision

Compare the current cold reset, allowlisted `TRUNCATE` plus reseeding, and
child-first transactional `DELETE` plus reseeding. Measure any required
`AUTO_INCREMENT` resets separately: `ALTER TABLE` is DDL, not part of the
transaction. Mark the fixture dirty until all reset steps and checks succeed.

Test repeated resets, missing tables, cancellation midway through reset, two
concurrent processes, first allocated IDs, leader acquisition, broker seeds,
and preservation of an unrelated sentinel table. Include a negative test proving
an unapproved database is rejected without a write.

On identical MySQL settings and runner resources, record cold and warm reset
latency, startup migration time, `CreateStream` latency and timeout counts, and
suite wall time across repeated runs. Report sample counts, median and tail
latency. Run `node_isolation`, `stream_management`, `cluster_and_atomicity`,
`failover_and_readiness`, `record_extent_flushed`, `kafka` and `mqtt` with
`cargo test --test <suite>` and the required isolated MySQL/object-store fixtures.
Keep the existing reset if the alternative cannot demonstrate a repeatable
speedup without changing isolation or fixture semantics.

For each implementation phase, run `cargo fmt --all -- --check`,
`cargo clippy --locked --workspace --all-targets -- -D warnings` and
`git diff --check` in addition to the focused tests above.
