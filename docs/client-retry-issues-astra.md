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
