# ClusterClient retry review — Phase 1

Reviewed `9db246ab` against `d269cef8` and the [Phase 1 plan](plan/client-sm-retry-and-test-db-reset.md).
**Verdict: request changes.** Six findings remain open. Locations refer to the
reviewed commit. The timestamp deadlock predates it.

`cargo test --locked -p client --lib` passed all 22 tests. The findings below
come from code inspection; the proposed regression cases have not been run.
They do not establish the cause of the original CI timeout.

## High priority

### 1. A cold-route append can lose its entire failover budget

**Location:** `components/client/src/cluster/append.rs:64–85,169–198` and the
equivalent branches in `append_batch` and `append_entries_with_writer_token`.

With no cached route, the client starts `sm_deadline` before discovering the
primary. The ExtentNode (EN) append then receives a full request timeout of its
own. If discovery takes 10 ms and the EN withholds its reply for 5 s, the 5 s
StreamManager (SM) deadline has already expired when the append fails.
`refresh_route_by_deadline` cannot issue a request, the seal is skipped, and
the retry loop exits. With a cached route, the same EN failure starts a fresh
SM recovery budget. The parent commit allowed recovery in both cases.

**Recommendation:** Separate initial route discovery from a single bounded
recovery budget, or reserve recovery time within an explicit end-to-end append
deadline. Apply the same policy to all three append paths. Preserve the writer
token, producer sequence and one-shot enqueue notification across retries.

**Regression test:** Run each append path with and without a cached route.
Have the first EN accept the append but withhold its reply, then have SM
publish a healthy successor. Assert the client attempts recovery in both cases,
uses the successor without an unnecessary seal, and respects the chosen bound.

### 2. Cached timestamp lookup can deadlock the shared route cache

**Location:** `components/client/src/cluster/admin.rs:334–357` (pre-existing).

The temporary guard in `if let Some(route) = self.routes.lock().await.get(...).cloned()`
lives through the successful branch, including the EN RPC. On `NotPrimary`,
`EpochStale`, `UnknownStream` or a network failure, the branch tries to lock
`routes` again to remove the stale entry. The task waits on its own guard.
Other streams using the same client can also block, and execution never reaches
the new SM fallback deadline.

**Recommendation:** Clone the route in a separate statement so the guard drops
before any network await. When evicting, check that the cached epoch and primary
still match the failed route so a concurrent refresh is not discarded.

**Regression test:** Prime the route cache, return `NotPrimary` or `EpochStale`
from the EN, and verify SM fallback completes under an outer timeout. Check
that another stream can access the cache while the first EN request is pending.
The timestamp test at `components/client/src/tests.rs:1840–1845` starts uncached.

## Medium priority

### 3. Publishing an SM session can overwrite a concurrent eviction's rotation

**Location:** `components/client/src/cluster/mod.rs:250–256,278–288`.

The connecting task publishes the new session under `sm_client`, releases
that lock, and only then stores `idx` into `sm_next_idx`. A fast-path caller
can use and invalidate the session between those writes. Invalidation advances
the index to the next peer, but the connecting task can overwrite it with the
failed peer's index. The next connection then targets the failed peer again.
The connect gate does not protect fast-path readers or invalidation.

**Recommendation:** Publish the session and index in one critical section.
Prefer keeping both in one mutex-protected state object. Preserve the
pointer-identity check and keep the connect gate separate from eviction.

**Regression test:** Use a synchronization hook or a state-machine test to
force immediate eviction during publication. Verify the next acquisition
targets the next peer and a stale eviction cannot remove a newer session.

### 4. Rollover and EN retries reset the SM deadline for one extent read

**Location:** `components/client/src/cluster/read.rs:100–107,153–175`.

`read_single_extent` creates `sm_deadline` inside the loop. Seven rollover
backoffs and one EN retry allow up to nine iterations, each with a new SM
budget. A slow but successful seek in each iteration can therefore multiply
the time spent resolving a single logical extent.

**Recommendation:** Establish the deadline before the loop, reuse it for
every seek, refresh and readiness check, and cap backoff by the remaining
time. Do not begin another seek after expiry.

**Regression test:** Delay successful seeks and have the EN repeatedly return
an empty mutable extent below the high watermark. Assert a single cumulative
deadline and no requests after expiry. Cover the EN retry branch as well.

### 5. A failed route refresh can be reported as an invalid offset

**Location:** `components/client/src/cluster/read.rs:110–137`.

When `Seek` returns `InvalidOffset` without a cached route, the client checks
whether placement is pending. If `DescribeStream` exhausts its transport
retries, `Err(_) => return Err(e)` returns the original `InvalidOffset`.
That hides a transport failure behind a domain error. After a partial read,
`read_bytes` also treats `InvalidOffset` as a normal stopping condition.

**Recommendation:** Propagate the refresh's `Network` or `Io` error without
adding another retry loop. Preserve the existing `UnknownStream` handling.

**Regression test:** Return `InvalidOffset` from the initial seek, then drop
or stall every refresh response. Assert that the terminal error is the
transport failure, not `InvalidOffset`, and that no extra seek is issued.

### 6. The 15-second recovery deadline excludes the final primary tail read

**Location:** `components/client/src/cluster/mod.rs:844–871`.

`seal_for_recovery` shares a deadline across readiness, sealing and successor
validation, but `get_extent_node_client` and `owner.query_primary_offset`
do not receive it. If readiness consumes nearly 15 s, EN slot contention,
connection establishment and a full additional RPC timeout can still follow.

**Recommendation:** Bound EN acquisition and the final query by the remaining
recovery time. Fail on expiry; never substitute an SM estimate for the live
primary's committed tail.

**Regression test:** Consume most of a short, injectable recovery budget before
publishing the successor. Separately stall EN acquisition and the offset reply.
Assert bounded failure, no SM offset fallback and no second epoch seal.

## Deadline test sensitivity

`components/client/src/tests.rs:1891–1900` allows 220 ms for two silent SM
endpoints with an 80 ms logical budget. Two independent 80 ms waits (about
160 ms) would also pass. Make the test distinguish those behaviors: assert
both peers were attempted and check the remaining budgets with a controlled
clock or instrumented helper. Retain a generous wall-clock timeout only as
a hang guard.

## Follow-up review — `71f31dac` against `9db246ab`

**Verdict: request changes.** The fix addresses the original six failure paths
and strengthens the two-peer deadline test. Four follow-up findings remain.
Locations below refer to `71f31dac`.

`cargo test --locked -p client --lib` passed all 28 tests. Finding 7 reproduced
under CPU contention; findings 8–10 are based on code inspection.

### 7. High — The EN retry test can count an SM transport retry as a re-seek

**Location:** `components/client/src/tests.rs:2625–2628,2670–2672,2726–2741`,
`read_single_extent_bounds_rollover_and_en_retries_to_single_deadline`, Case B.

Case B shares Case A's 25 ms mock `Seek` delay. With a 55 ms logical deadline
and two attempts, `execute_sm` gives the first attempt at most 27.5 ms. That
leaves only 2.5 ms for connection setup, scheduling and network overhead. If
the first response misses its deadline, the client can legitimately retry the
initial `Seek` before the EN ever receives a read. The assertion counts both
requests and cannot tell that sequence from a re-seek after an EN failure.

**Reproduction:** The isolated test passed 50/50 sequential runs. With 12
concurrent test processes sharing one CPU, 5 of 120 runs failed. The observed
assertion at `tests.rs:2737` expected one seek and counted two. This reproduces
the flaky assertion, not a production request sent after deadline expiry.

**Recommendation:** Delay SM replies only in Case A. In Case B, reply to the
initial seek immediately and have the EN signal receipt of `Read` before
withholding its reply. Track seeks after that signal separately from initial
transport attempts. Assert that the EN was reached, the read timed out and no
subsequent seek was issued. Repeat under the same CPU contention.

### 8. Medium — The recovery tail query can exceed the configured RPC timeout

**Location:** `components/client/src/cluster/mod.rs:941–950,961–981`,
`seal_for_recovery_with_timeout`.

The final `query_offset_classified` receives the entire remaining recovery
budget. Its predecessor, `owner.query_primary_offset`, used the configured
per-request timeout. With a 15 s recovery deadline, a 5 s request timeout and
100 ms spent reaching the successor, a silent EN can now hold the query for
nearly 14.9 s. The seal RPC already honors both limits.

**Recommendation:** Pass `tail_budget.min(self.request_timeout)` to the final
query. Keep `require_active_primary = true` and never substitute an SM estimate.

**Regression test:** Add the inverse of the existing 90 ms recovery / 5 s RPC
case: use a long recovery budget and a short request timeout. Publish the
successor promptly, confirm the EN received `QueryOffset`, then withhold its
reply. Verify the shorter deadline wins without a second seal or SM fallback.

### 9. Medium — Timestamp fallback can overwrite or evict a newer route

**Location:** `components/client/src/cluster/admin.rs:403–424,448–460`,
`lookup_timestamp` (pre-existing mutable-extent fallback).

The cached fast path now checks the failed route before eviction. The fallback
still inserts a route unconditionally after `SeekTimestamp` and removes it
unconditionally on a stale-route or network error. A delayed epoch-2 SM reply
can overwrite a concurrently installed epoch-3 route. If epoch 3 arrives while
the epoch-2 EN lookup is in flight, the older failure can instead remove it.
The new fast-path test returns an exact SM match, bypassing both operations.

**Recommendation:** Use shared route-cache helpers that reject publication of
an older epoch and evict only when the current epoch and primary address still
match the failed route. Keep network awaits outside the cache lock.

**Regression test:** Return a mutable extent rather than an exact timestamp
match. In separate cases, install epoch 3 before releasing the epoch-2 SM
response and before releasing the epoch-2 EN error. Verify epoch 3 survives
both interleavings.

### 10. Low — Rollover deadline expiry reports inconsistent errors

**Location:** `components/client/src/cluster/read.rs:104–110,167–190` and
`components/client/src/tests.rs:2712–2718`.

Expiry at loop entry returns `Network`, but expiry just after an empty mutable
read below the high watermark returns `ExtentImmutable`, even with rollover
retries left. The test accepts either result. Elapsed time alone does not
establish that the extent became immutable.

**Recommendation:** Report the same timeout error wherever the cumulative
deadline stops rollover polling. Reserve `ExtentImmutable` for exhausting the
rollover retry policy or observing an immutable extent.

**Regression test:** Exercise expiry during the EN read and during rollover
backoff, asserting the same timeout in both cases. Separately exhaust the
rollover retry count with time remaining and assert `ExtentImmutable`.
